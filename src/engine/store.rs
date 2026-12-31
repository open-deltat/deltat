//! In-memory resource state: the `DashMap`s the engine reads and writes.
//!
//! Owns the resource table plus the entity-to-resource and child/parent indexes, and applies
//! each `Event` to them. Keeping the maps here lets the rest of the engine treat state access
//! as method calls rather than reaching into shared containers.

use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use ulid::Ulid;

use crate::model::*;

use super::SharedResourceState;

pub struct InMemoryStore {
    resources: DashMap<Ulid, SharedResourceState>,
    entity_to_resource: DashMap<Ulid, Ulid>,
    children: DashMap<Ulid, Vec<Ulid>>,
    /// child -> parent. `parent_id` is immutable after creation (no re-parent op), so this lock-free
    /// index lets any ancestor walk read the parent chain WITHOUT holding or awaiting resource locks.
    /// That breaks the ABBA cycle between upward walks and batch lock acquisition.
    parents: DashMap<Ulid, Ulid>,
}

impl Default for InMemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

impl InMemoryStore {
    pub fn new() -> Self {
        Self {
            resources: DashMap::new(),
            entity_to_resource: DashMap::new(),
            children: DashMap::new(),
            parents: DashMap::new(),
        }
    }

    // ── Resource CRUD ────────────────────────────────────────

    pub fn resource_count(&self) -> usize {
        self.resources.len()
    }

    /// How many records a freshly compacted log holds: one for each resource, rule, hold and booking.
    pub fn record_count(&self) -> usize {
        self.resources.len() + self.entity_to_resource.len()
    }

    pub fn contains_resource(&self, id: &Ulid) -> bool {
        self.resources.contains_key(id)
    }

    pub fn get_resource(&self, id: &Ulid) -> Option<SharedResourceState> {
        self.resources.get(id).map(|e| e.value().clone())
    }

    pub fn insert_resource(&self, id: Ulid, state: SharedResourceState) {
        // Record the immutable parent link into the lock-free index. At insert time the Arc is
        // freshly created and uncontended, so try_read always succeeds. Reading it here (rather than
        // in add_child) keeps the index correct for every insertion path, including WAL replay and
        // tests that build a store directly without going through add_child.
        if let Ok(guard) = state.try_read()
            && let Some(pid) = guard.parent_id
        {
            self.parents.insert(id, pid);
        }
        self.resources.insert(id, state);
    }

    /// Take a resource out of every index, with everything on it: an id left behind would resolve to a
    /// resource that is gone, and could never be used again.
    pub fn remove_resource(&self, rs: &ResourceState) {
        for interval in &rs.intervals {
            self.unmap_entity(&interval.id);
        }
        if let Some(pid) = rs.parent_id {
            self.remove_child(&pid, &rs.id);
        }
        self.parents.remove(&rs.id);
        self.resources.remove(&rs.id);
    }

    /// The parent of `child`, read lock-free. `None` for a root (or unknown) resource.
    pub fn get_parent(&self, child: &Ulid) -> Option<Ulid> {
        self.parents.get(child).map(|e| *e.value())
    }

    /// Drop `child`'s entry from the lock-free parent index. Only the startup orphan sweep uses
    /// this: parent links are otherwise immutable, so no live path ever re-parents.
    pub fn detach_parent(&self, child: &Ulid) {
        self.parents.remove(child);
    }

    pub fn resource_ids(&self) -> Vec<Ulid> {
        self.resources.iter().map(|e| *e.key()).collect()
    }

    // ── Entity index ─────────────────────────────────────────

    pub fn get_resource_for_entity(&self, entity_id: &Ulid) -> Option<Ulid> {
        self.entity_to_resource.get(entity_id).map(|e| *e.value())
    }

    pub fn map_entity(&self, entity_id: Ulid, resource_id: Ulid) {
        self.entity_to_resource.insert(entity_id, resource_id);
    }

    /// `map_entity`, unless something has the id already. Returns whether the id was free.
    pub fn claim_entity(&self, entity_id: Ulid, resource_id: Ulid) -> bool {
        match self.entity_to_resource.entry(entity_id) {
            Entry::Vacant(free) => {
                free.insert(resource_id);
                true
            }
            Entry::Occupied(_) => false,
        }
    }

    pub fn unmap_entity(&self, entity_id: &Ulid) {
        self.entity_to_resource.remove(entity_id);
    }

    // ── Children index ───────────────────────────────────────

    pub fn add_child(&self, parent_id: Ulid, child_id: Ulid) {
        self.children.entry(parent_id).or_default().push(child_id);
    }

    pub fn remove_child(&self, parent_id: &Ulid, child_id: &Ulid) {
        if let Some(mut kids) = self.children.get_mut(parent_id) {
            kids.retain(|c| c != child_id);
        }
    }

    pub fn get_children(&self, parent_id: &Ulid) -> Vec<Ulid> {
        self.children
            .get(parent_id)
            .map(|e| e.value().clone())
            .unwrap_or_default()
    }

    pub fn has_children(&self, parent_id: &Ulid) -> bool {
        self.children
            .get(parent_id)
            .is_some_and(|kids| !kids.is_empty())
    }

    // ── Event application ────────────────────────────────────

    pub fn apply_event(&self, rs: &mut ResourceState, event: &Event) {
        match event {
            Event::RuleAdded {
                id,
                resource_id,
                span,
                blocking,
            } => {
                let kind = if *blocking {
                    IntervalKind::Blocking
                } else {
                    IntervalKind::NonBlocking
                };
                rs.insert_interval(Interval {
                    id: *id,
                    span: *span,
                    kind,
                });
                self.map_entity(*id, *resource_id);
            }
            Event::RuleUpdated {
                id,
                resource_id,
                span,
                blocking,
            } => {
                rs.remove_interval(*id);
                let kind = if *blocking {
                    IntervalKind::Blocking
                } else {
                    IntervalKind::NonBlocking
                };
                rs.insert_interval(Interval {
                    id: *id,
                    span: *span,
                    kind,
                });
                self.map_entity(*id, *resource_id);
            }
            Event::RuleRemoved { id, .. } => {
                rs.remove_interval(*id);
                self.unmap_entity(id);
            }
            Event::HoldPlaced {
                id,
                resource_id,
                span,
                expires_at,
            } => {
                rs.insert_interval(Interval {
                    id: *id,
                    span: *span,
                    kind: IntervalKind::Hold {
                        expires_at: *expires_at,
                    },
                });
                self.map_entity(*id, *resource_id);
            }
            Event::HoldReleased { id, .. } => {
                rs.remove_interval(*id);
                self.unmap_entity(id);
            }
            Event::BookingConfirmed {
                id,
                resource_id,
                span,
                label,
            } => {
                rs.insert_interval(Interval {
                    id: *id,
                    span: *span,
                    kind: IntervalKind::Booking { label: label.clone() },
                });
                self.map_entity(*id, *resource_id);
            }
            Event::BookingCancelled { id, .. } => {
                rs.remove_interval(*id);
                self.unmap_entity(id);
            }
            Event::ResourceUpdated {
                name,
                capacity,
                buffer_after,
                ..
            } => {
                // Overwrite ONLY the fields the update actually carried (Some(_)); a `None` field
                // was absent from the SET list and must be left as is, so a partial
                // `SET buffer_after = ...` cannot wipe name or capacity.
                if let Some(name) = name {
                    rs.name = name.clone();
                }
                if let Some(capacity) = capacity {
                    rs.capacity = *capacity;
                }
                if let Some(buffer_after) = buffer_after {
                    rs.buffer_after = *buffer_after;
                }
            }
            Event::HoldsCommitted { commits } => {
                // Only this resource's entries: the others belong to resources whose guards the
                // caller applies the same event to.
                let own = rs.id;
                for commit in commits.iter().filter(|c| c.resource_id == own) {
                    for event in commit.events() {
                        self.apply_event(rs, &event);
                    }
                }
            }
            Event::ResourceCreated { .. } | Event::ResourceDeleted { .. } => {}
        }
    }
}
