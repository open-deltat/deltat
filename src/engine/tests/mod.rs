//! Engine test suite, split along the section banners of the former single tests.rs.

pub(crate) mod helpers;

mod admission;
mod basics;
mod batch;
mod capacity_buffer;
mod compaction_merge;
mod conflicts;
mod counter_offer;
mod deletion;
mod entity_ids;
mod gc;
mod hardening;
mod hierarchy;
mod hierarchy_toctou;
mod limits;
mod metrics;
mod multi_availability;
mod multi_hold;
mod queries;
mod read_path;
mod verticals;
mod wal_durability;
mod whole_tenant;
