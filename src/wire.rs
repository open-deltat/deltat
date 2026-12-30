//! The pgwire server: the transport that runs commands and streams results back.
//!
//! It drives the startup handshake, the simple and extended query protocols, and LISTEN/NOTIFY
//! forwarding. A parsed [`crate::command::Command`] becomes engine calls whose rows it encodes,
//! and this is where a connection's lifetime and subscription limits are enforced.

use std::collections::{HashMap, HashSet};
use std::fmt::Debug;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use futures::stream;
use futures::{Sink, SinkExt, StreamExt};
use pgwire::api::portal::{Format, Portal};
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use pgwire::api::results::{
    DataRowEncoder, DescribePortalResponse, DescribeStatementResponse, FieldFormat, FieldInfo,
    QueryResponse, Response, Tag,
};
use pgwire::api::stmt::{QueryParser, StoredStatement};
use pgwire::api::store::PortalStore;
use pgwire::api::{ClientInfo, ClientPortalStore, NoopHandler, PgWireConnectionState, Type};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::response::NotificationResponse;
use pgwire::messages::PgWireBackendMessage;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::codec::Framed;
use ulid::Ulid;

use crate::auth::{DeltaTAuthSource, DeltaTStartupHandler};
use crate::engine::{Blocker, Engine};
use crate::limits::{
    COUNTER_OFFER_MAX, MAX_PARAMS, MAX_QUERY_LEN, MAX_SUBSCRIPTIONS_PER_CONNECTION, NOTIFY_QUEUE_PER_CONNECTION,
};
use crate::model::*;
use crate::notify::{lagged_payload, Notice};
use crate::command::{Command, ResourceFilter};
use crate::sql;
use crate::tenant::TenantManager;

// ── Subscription plumbing ────────────────────────────────────────

pub enum SubscriptionCommand {
    Subscribe(Ulid),
    Unsubscribe(Ulid),
    UnsubscribeAll,
}

pub struct DeltaTHandler {
    tenant_manager: Arc<TenantManager>,
    query_parser: Arc<DeltaTQueryParser>,
    subscribe_tx: Option<mpsc::UnboundedSender<SubscriptionCommand>>,
    /// Resources this connection LISTENs to, shared with its connection loop. LISTEN is answered
    /// here, before the loop creates the forwarder, so the per-connection limit has to be enforced
    /// here too: the loop enforcing it alone meant a LISTEN over the limit answered success and
    /// then silently delivered nothing.
    listening: Arc<Mutex<HashSet<Ulid>>>,
    slow_query_threshold_ms: u64,
    /// How many alternative spans a refusal may carry. `0` disables the feature entirely, which is
    /// the kill switch: an error then looks exactly as it did before this existed.
    ///
    /// Server-side by deliberate choice, never a GUC or a startup parameter. A connection pooler
    /// strips startup keys and discards session `SET`, and because an empty offer legitimately
    /// emits no DETAIL, a client could not tell "disabled" from "nothing to offer".
    counter_offer_limit: usize,
}

impl DeltaTHandler {
    #[allow(dead_code)]
    pub fn new(tenant_manager: Arc<TenantManager>) -> Self {
        Self {
            tenant_manager,
            query_parser: Arc::new(DeltaTQueryParser),
            subscribe_tx: None,
            listening: Arc::default(),
            slow_query_threshold_ms: 0,
            counter_offer_limit: Self::configured_counter_offer_limit(),
        }
    }

    pub fn with_subscriptions(
        tenant_manager: Arc<TenantManager>,
        subscribe_tx: mpsc::UnboundedSender<SubscriptionCommand>,
    ) -> Self {
        Self {
            tenant_manager,
            query_parser: Arc::new(DeltaTQueryParser),
            subscribe_tx: Some(subscribe_tx),
            listening: Arc::default(),
            slow_query_threshold_ms: 0,
            counter_offer_limit: Self::configured_counter_offer_limit(),
        }
    }

    /// The set of resources this connection LISTENs to, for the connection loop to keep in step
    /// when a forwarder ends (its resource was deleted) or cannot be started.
    pub fn listening(&self) -> Arc<Mutex<HashSet<Ulid>>> {
        self.listening.clone()
    }

    pub fn with_slow_query_threshold(mut self, threshold_ms: u64) -> Self {
        self.slow_query_threshold_ms = threshold_ms;
        self
    }

    /// Clamped rather than validated: an operator asking for 50 alternatives wants "more", and
    /// silently capping is friendlier than refusing to start over a cosmetic number.
    pub fn with_counter_offer_limit(mut self, limit: usize) -> Self {
        self.counter_offer_limit = limit.min(COUNTER_OFFER_MAX);
        self
    }

    /// How many alternatives a refusal may carry, from `DELTAT_COUNTER_OFFER`.
    ///
    /// Read lazily and cached rather than threaded through the connection setup, so a handler
    /// built anywhere (including in tests) gets the configured value instead of whatever the
    /// nearest call site remembered to pass. Unset means the default; `0` disables the feature;
    /// unparseable means the default, because a typo should not silently turn off a feature.
    fn configured_counter_offer_limit() -> usize {
        static LIMIT: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
        *LIMIT.get_or_init(|| {
            std::env::var("DELTAT_COUNTER_OFFER")
                .ok()
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(COUNTER_OFFER_MAX)
                .min(COUNTER_OFFER_MAX)
        })
    }

    /// The tenant is the pgwire database name; each tenant gets its own engine and WAL.
    fn tenant_name<C: ClientInfo>(client: &C) -> String {
        client
            .metadata()
            .get("database")
            .cloned()
            .unwrap_or_else(|| "default".to_string())
    }

    /// Resolves the client's engine and the tenant label every per-query metric carries.
    /// The label is the sanitized name engines are keyed on, not the raw database name:
    /// raw aliases that differ only in stripped punctuation ("acme!", "a.c.m.e") all reach
    /// tenant "acme"'s engine, so labeling with the raw name would mint a fresh series per
    /// alias and the exporter's cardinality would no longer be bounded by MAX_TENANTS.
    fn resolve_engine<C: ClientInfo>(&self, client: &C) -> PgWireResult<(Arc<Engine>, String)> {
        let db = Self::tenant_name(client);
        let tenant = TenantManager::sanitize(&db).map_err(tenant_err)?;
        let engine = self.tenant_manager.get_or_create(&db).map_err(tenant_err)?;
        Ok((engine, tenant))
    }

    fn parse_channel_resource_id(channel: &str) -> PgWireResult<Ulid> {
        let resource_id_str = channel.strip_prefix("resource_").ok_or_else(|| {
            PgWireError::UserError(Box::new(ErrorInfo::new(
                "ERROR".into(),
                "42000".into(),
                format!("invalid channel: {channel} (expected resource_{{id}})"),
            )))
        })?;
        Ulid::from_string(resource_id_str).map_err(|e| {
            PgWireError::UserError(Box::new(ErrorInfo::new(
                "ERROR".into(),
                "42000".into(),
                format!("bad ULID in channel: {e}"),
            )))
        })
    }

    /// The single statement funnel for both protocols: length check, parse, execute, metrics.
    ///
    /// The clock opens before the parse so a statement's recorded latency includes parsing, and
    /// a statement rejected before execution still lands in PARSE_ERRORS_TOTAL: a rejection
    /// that appears in no metric goes unnoticed.
    async fn run_statement(
        &self,
        engine: &Engine,
        tenant: &str,
        sql: &str,
        format: &Format,
    ) -> PgWireResult<Vec<Response>> {
        let start = std::time::Instant::now();
        let parsed = enforce_query_len(sql.len()).and_then(|()| sql::parse_sql(sql).map_err(sql_err));
        let cmd = match parsed {
            Ok(cmd) => cmd,
            Err(e) => {
                metrics::counter!(crate::observability::PARSE_ERRORS_TOTAL).increment(1);
                return Err(e);
            }
        };
        self.execute_command(engine, tenant, cmd, format, start).await
    }

    /// `start` is the caller's clock, opened before parsing, so the recorded duration covers
    /// the whole statement rather than just engine time.
    async fn execute_command(
        &self,
        engine: &Engine,
        tenant: &str,
        cmd: Command,
        format: &Format,
        start: std::time::Instant,
    ) -> PgWireResult<Vec<Response>> {
        let label = crate::observability::command_label(&cmd);
        let looks_up_one = matches!(cmd, Command::SelectBooking { .. } | Command::SelectHold { .. });
        let result = self.execute_command_inner(engine, cmd, format).await;
        // Holds, bookings and commits reach memory before the disk (#25). Whoever is refused because an
        // id is gone or taken, or looks one up, may take the answer as proof, so it waits until a crash
        // can no longer take it back (INV-12). Lists do not wait: it would cost every read beside a
        // write a flush. Here and not in the engine, because every answer passes here with no lock held.
        let tells_what_exists = match &result {
            Ok(_) => looks_up_one,
            Err(WireError::Engine { cause, .. }) => cause.tells_what_exists(),
            Err(WireError::Pg(_)) => false,
        };
        let result = if tells_what_exists {
            engine.settled().await.map_err(WireError::from).and(result)
        } else {
            result
        };
        let elapsed = start.elapsed();
        // "kind" separates the expected steady state (conflicts) from real failures. Values stay
        // bounded: the EngineError kinds plus "none" (success) and "other" (non-engine errors).
        let (status, kind) = match &result {
            Ok(_) => ("ok", "none"),
            Err(WireError::Engine { cause, .. }) => ("error", cause.kind()),
            Err(WireError::Pg(_)) => ("error", "other"),
        };
        record_query_metrics(
            label,
            status,
            kind,
            tenant,
            elapsed,
            crate::observability::enabled(),
        );
        record_slow_query(label, tenant, elapsed, self.slow_query_threshold_ms);
        result.map_err(PgWireError::from)
    }

    async fn execute_command_inner(
        &self,
        engine: &Engine,
        cmd: Command,
        format: &Format,
    ) -> Result<Vec<Response>, WireError> {
        match cmd {
            Command::InsertResource {
                id,
                parent_id,
                name,
                capacity,
                buffer_after,
            } => {
                engine
                    .create_resource(id, parent_id, name, capacity, buffer_after)
                    .await?;
                Ok(vec![Response::Execution(insert_tag(1))])
            }
            Command::BatchInsertResources { resources } => {
                let count = resources.len();
                engine.batch_create_resources(resources).await?;
                Ok(vec![Response::Execution(insert_tag(count))])
            }
            Command::DeleteResource { id } => {
                engine.delete_resource(id).await?;
                Ok(vec![Response::Execution(Tag::new("DELETE").with_rows(1))])
            }
            Command::InsertRule {
                id,
                resource_id,
                start,
                end,
                blocking,
            } => {
                let span = Span::try_new(start, end).map_err(span_err)?;
                engine
                    .add_rule(id, resource_id, span, blocking)
                    .await?;
                Ok(vec![Response::Execution(insert_tag(1))])
            }
            Command::BatchInsertRules { rules } => {
                let count = rules.len();
                let batch: Vec<_> = rules
                    .into_iter()
                    .map(|(id, resource_id, start, end, blocking)| {
                        Span::try_new(start, end)
                            .map(|span| (id, resource_id, span, blocking))
                            .map_err(span_err)
                    })
                    .collect::<PgWireResult<Vec<_>>>()?;
                engine.batch_add_rules(batch).await?;
                Ok(vec![Response::Execution(insert_tag(count))])
            }
            Command::DeleteRule { id } => {
                engine.remove_rule(id).await?;
                Ok(vec![Response::Execution(Tag::new("DELETE").with_rows(1))])
            }
            Command::InsertHold {
                id,
                resource_id,
                start,
                end,
                expires_at,
            } => {
                let span = Span::try_new(start, end).map_err(span_err)?;
                engine
                    .place_hold_offering(id, resource_id, span, expires_at, self.counter_offer_limit)
                    .await
                    .map_err(|r| refused(r, resource_id))?;
                Ok(vec![Response::Execution(insert_tag(1))])
            }
            Command::DeleteHold { id } => {
                engine.release_hold(id).await?;
                Ok(vec![Response::Execution(Tag::new("DELETE").with_rows(1))])
            }
            Command::CommitHold { hold_id, booking_id, label } => {
                engine
                    .commit_holds_offering(vec![(hold_id, booking_id, label)], self.counter_offer_limit)
                    .await
                    .map_err(refused_commit)?;
                Ok(vec![Response::Execution(Tag::new("UPDATE").with_rows(1))])
            }
            Command::InsertBooking {
                id,
                resource_id,
                start,
                end,
                label,
            } => {
                let span = Span::try_new(start, end).map_err(span_err)?;
                engine
                    .confirm_booking_offering(id, resource_id, span, label, self.counter_offer_limit)
                    .await
                    .map_err(|r| refused(r, resource_id))?;
                Ok(vec![Response::Execution(insert_tag(1))])
            }
            Command::BatchInsertBookings { bookings } => {
                let count = bookings.len();
                let batch: Vec<_> = bookings
                    .into_iter()
                    .map(|(id, resource_id, start, end, label)| {
                        Span::try_new(start, end)
                            .map(|span| (id, resource_id, span, label))
                            .map_err(span_err)
                    })
                    .collect::<PgWireResult<Vec<_>>>()?;
                engine
                    .batch_confirm_bookings(batch)
                    .await?;
                Ok(vec![Response::Execution(insert_tag(count))])
            }
            Command::BatchInsertHolds { holds } => {
                let count = holds.len();
                let batch: Vec<_> = holds
                    .into_iter()
                    .map(|(id, resource_id, start, end, expires_at)| {
                        Span::try_new(start, end)
                            .map(|span| (id, resource_id, span, expires_at))
                            .map_err(span_err)
                    })
                    .collect::<PgWireResult<Vec<_>>>()?;
                engine.batch_place_holds(batch).await?;
                Ok(vec![Response::Execution(insert_tag(count))])
            }
            Command::CommitHolds { commits } => {
                // An INSERT of bookings, so the tag counts bookings created, as a batch booking's does.
                let count = commits.len();
                engine
                    .commit_holds_offering(commits, self.counter_offer_limit)
                    .await
                    .map_err(refused_commit)?;
                Ok(vec![Response::Execution(insert_tag(count))])
            }
            Command::DeleteBooking { id } => {
                engine.cancel_booking(id).await?;
                Ok(vec![Response::Execution(Tag::new("DELETE").with_rows(1))])
            }
            Command::SelectAvailability {
                resource_id,
                start,
                end,
                min_duration,
            } => {
                let slots = engine
                    .compute_availability(resource_id, start, end, min_duration)
                    .await?;

                let schema = Arc::new(in_format(availability_schema(), format)?);

                let rid_str = resource_id.to_string();
                let rows: Vec<PgWireResult<_>> = slots
                    .into_iter()
                    .map(|slot| {
                        let mut encoder = DataRowEncoder::new(schema.clone());
                        encoder.encode_field(&rid_str)?;
                        encoder.encode_field(&slot.start)?;
                        encoder.encode_field(&slot.end)?;
                        Ok(encoder.take_row())
                    })
                    .collect();

                Ok(vec![Response::Query(QueryResponse::new(
                    schema,
                    stream::iter(rows),
                ))])
            }
            Command::SelectMultiAvailability {
                resource_ids,
                start,
                end,
                min_available,
                min_duration,
            } => {
                let slots = engine
                    .compute_multi_availability(&resource_ids, start, end, min_available, min_duration)
                    .await?;

                let schema = Arc::new(in_format(multi_availability_schema(), format)?);

                let rows: Vec<PgWireResult<_>> = slots
                    .into_iter()
                    .map(|slot| {
                        let mut encoder = DataRowEncoder::new(schema.clone());
                        encoder.encode_field(&slot.start)?;
                        encoder.encode_field(&slot.end)?;
                        Ok(encoder.take_row())
                    })
                    .collect();

                Ok(vec![Response::Query(QueryResponse::new(
                    schema,
                    stream::iter(rows),
                ))])
            }
            Command::SelectAvailabilityMulti {
                resource_ids,
                start,
                end,
                min_duration,
            } => {
                let slots = engine
                    .get_availability_multi(&resource_ids, start, end, min_duration)
                    .await?;

                // Per-resource rows reuse the single-availability schema (resource_id, start, end).
                let schema = Arc::new(in_format(availability_schema(), format)?);

                let rows: Vec<PgWireResult<_>> = slots
                    .into_iter()
                    .map(|(rid, slot)| {
                        let mut encoder = DataRowEncoder::new(schema.clone());
                        encoder.encode_field(&rid.to_string())?;
                        encoder.encode_field(&slot.start)?;
                        encoder.encode_field(&slot.end)?;
                        Ok(encoder.take_row())
                    })
                    .collect();

                Ok(vec![Response::Query(QueryResponse::new(
                    schema,
                    stream::iter(rows),
                ))])
            }
            Command::UpdateResource { id, name, capacity, buffer_after } => {
                engine
                    .update_resource(id, name, capacity, buffer_after)
                    .await?;
                Ok(vec![Response::Execution(Tag::new("UPDATE").with_rows(1))])
            }
            Command::UpdateRule { id, start, end, blocking } => {
                let span = Span::try_new(start, end).map_err(span_err)?;
                engine
                    .update_rule(id, span, blocking)
                    .await?;
                Ok(vec![Response::Execution(Tag::new("UPDATE").with_rows(1))])
            }
            Command::SelectResources { filter } => {
                let filtered: Vec<_> = match filter {
                    ResourceFilter::Id(id) => engine.resource_info(&id).await.into_iter().collect(),
                    ResourceFilter::All => engine.list_resources().await,
                    ResourceFilter::Roots => {
                        engine.list_resources().await.into_iter().filter(|r| r.parent_id.is_none()).collect()
                    }
                    ResourceFilter::ChildrenOf(pid) => {
                        engine.list_resources().await.into_iter().filter(|r| r.parent_id == Some(pid)).collect()
                    }
                };

                Ok(encode_rows(Arc::new(in_format(resources_schema(), format)?), filtered, |e, r| {
                    e.encode_field(&r.id.to_string())?;
                    e.encode_field(&r.parent_id.map(|p| p.to_string()))?;
                    e.encode_field(&r.name)?;
                    e.encode_field(&(r.capacity as i64))?;
                    e.encode_field(&r.buffer_after)
                }))
            }
            Command::SelectRules { resource_id } => {
                let rules = engine.get_rules(resource_id).await?;
                Ok(encode_rows(Arc::new(in_format(rules_schema(), format)?), rules, |e, r| {
                    e.encode_field(&r.id.to_string())?;
                    e.encode_field(&r.resource_id.to_string())?;
                    e.encode_field(&r.start)?;
                    e.encode_field(&r.end)?;
                    e.encode_field(&r.blocking)
                }))
            }
            Command::SelectBookings { resource_id, filters } => {
                Ok(encode_bookings(engine.get_bookings(resource_id, &filters).await?, format)?)
            }
            Command::SelectHolds { resource_id, filters } => {
                Ok(encode_holds(engine.get_holds(resource_id, &filters).await?, format)?)
            }
            Command::SelectBooking { id } => {
                Ok(encode_bookings(engine.get_booking(id).await.into_iter().collect(), format)?)
            }
            Command::SelectHold { id } => Ok(encode_holds(engine.get_hold(id).await.into_iter().collect(), format)?),
            Command::SelectBookingsMulti { resource_ids, filters } => {
                Ok(encode_bookings(engine.get_bookings_multi(&resource_ids, &filters).await?, format)?)
            }
            Command::SelectHoldsMulti { resource_ids, filters } => {
                Ok(encode_holds(engine.get_holds_multi(&resource_ids, &filters).await?, format)?)
            }
            Command::Listen { channel } => {
                let resource_id = Self::parse_channel_resource_id(&channel)?;
                // Reject a LISTEN on a resource that does not exist. Subscribing would create a
                // NotifyHub broadcast channel (a 256-slot ring) that is reclaimed only on
                // delete_resource, so reconnect-and-LISTEN cycles on bogus ids would grow tenant
                // memory without bound. This is the sole origin of Subscribe commands, so gating
                // here keeps the forwarder path free of phantom subscriptions.
                if engine.get_resource(&resource_id).is_none() {
                    return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                        "ERROR".into(),
                        "42704".into(),
                        format!("resource does not exist: {resource_id}"),
                    )))
                    .into());
                }
                {
                    let mut listening = self.listening.lock().unwrap_or_else(PoisonError::into_inner);
                    // A resource deleted while listened to keeps its slot until the forwarder loop
                    // prunes it on the next Subscribe, and a refused LISTEN never sends one. So at
                    // the limit, forget deleted resources here before refusing.
                    if !listening.contains(&resource_id) && listening.len() >= MAX_SUBSCRIPTIONS_PER_CONNECTION {
                        listening.retain(|id| engine.get_resource(id).is_some());
                    }
                    if !listening.contains(&resource_id) && listening.len() >= MAX_SUBSCRIPTIONS_PER_CONNECTION {
                        return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                            "ERROR".into(),
                            "54000".into(),
                            format!(
                                "this connection already listens to {MAX_SUBSCRIPTIONS_PER_CONNECTION} resources; UNLISTEN one or open another connection"
                            ),
                        )))
                        .into());
                    }
                    listening.insert(resource_id);
                }
                if let Some(ref tx) = self.subscribe_tx {
                    let _ = tx.send(SubscriptionCommand::Subscribe(resource_id));
                }
                Ok(vec![Response::Execution(Tag::new("LISTEN"))])
            }
            Command::Unlisten { channel } => {
                let resource_id = Self::parse_channel_resource_id(&channel)?;
                self.listening.lock().unwrap_or_else(PoisonError::into_inner).remove(&resource_id);
                if let Some(ref tx) = self.subscribe_tx {
                    let _ = tx.send(SubscriptionCommand::Unsubscribe(resource_id));
                }
                Ok(vec![Response::Execution(Tag::new("UNLISTEN"))])
            }
            Command::UnlistenAll => {
                self.listening.lock().unwrap_or_else(PoisonError::into_inner).clear();
                if let Some(ref tx) = self.subscribe_tx {
                    let _ = tx.send(SubscriptionCommand::UnsubscribeAll);
                }
                Ok(vec![Response::Execution(Tag::new("UNLISTEN"))])
            }
        }
    }
}

/// Encode a homogeneous row set into one `QueryResponse`, applying `encode` per item.
/// The Select* read commands differ only in schema and per-row fields, so they share this.
fn encode_rows<T>(
    schema: Arc<Vec<FieldInfo>>,
    items: Vec<T>,
    encode: impl Fn(&mut DataRowEncoder, &T) -> PgWireResult<()>,
) -> Vec<Response> {
    let rows: Vec<PgWireResult<_>> = items
        .into_iter()
        .map(|item| {
            let mut encoder = DataRowEncoder::new(schema.clone());
            encode(&mut encoder, &item)?;
            Ok(encoder.take_row())
        })
        .collect();
    vec![Response::Query(QueryResponse::new(schema, stream::iter(rows)))]
}

/// Put a result schema into the format the client asked for in Bind. Rows are encoded from the same
/// schema that announces them, so what is described and what is sent cannot disagree.
///
/// `Format::format_for` indexes the client's list unchecked, so a list shorter than the row is
/// refused first; it would otherwise panic the connection. SQLSTATE 08P01 = protocol_violation.
fn in_format(schema: Vec<FieldInfo>, format: &Format) -> PgWireResult<Vec<FieldInfo>> {
    if let Format::Individual(codes) = format
        && codes.len() < schema.len()
    {
        return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
            "ERROR".into(),
            "08P01".into(),
            format!("bind message has {} result formats but query has {} columns", codes.len(), schema.len()),
        ))));
    }
    Ok(schema
        .into_iter()
        .enumerate()
        .map(|(i, f)| {
            FieldInfo::new(f.name().into(), f.table_id(), f.column_id(), f.datatype().clone(), format.format_for(i))
        })
        .collect())
}

fn encode_bookings(bookings: Vec<BookingInfo>, format: &Format) -> PgWireResult<Vec<Response>> {
    Ok(encode_rows(Arc::new(in_format(bookings_schema(), format)?), bookings, |e, b| {
        e.encode_field(&b.id.to_string())?;
        e.encode_field(&b.resource_id.to_string())?;
        e.encode_field(&b.start)?;
        e.encode_field(&b.end)?;
        e.encode_field(&b.label)
    }))
}

fn encode_holds(holds: Vec<HoldInfo>, format: &Format) -> PgWireResult<Vec<Response>> {
    Ok(encode_rows(Arc::new(in_format(holds_schema(), format)?), holds, |e, h| {
        e.encode_field(&h.id.to_string())?;
        e.encode_field(&h.resource_id.to_string())?;
        e.encode_field(&h.start)?;
        e.encode_field(&h.end)?;
        e.encode_field(&h.expires_at)
    }))
}

fn availability_schema() -> Vec<FieldInfo> {
    vec![
        FieldInfo::new(
            "resource_id".into(),
            None,
            None,
            Type::VARCHAR,
            FieldFormat::Text,
        ),
        FieldInfo::new("start".into(), None, None, Type::INT8, FieldFormat::Text),
        FieldInfo::new("end".into(), None, None, Type::INT8, FieldFormat::Text),
    ]
}

fn multi_availability_schema() -> Vec<FieldInfo> {
    vec![
        FieldInfo::new("start".into(), None, None, Type::INT8, FieldFormat::Text),
        FieldInfo::new("end".into(), None, None, Type::INT8, FieldFormat::Text),
    ]
}

fn resources_schema() -> Vec<FieldInfo> {
    vec![
        FieldInfo::new("id".into(), None, None, Type::VARCHAR, FieldFormat::Text),
        FieldInfo::new("parent_id".into(), None, None, Type::VARCHAR, FieldFormat::Text),
        FieldInfo::new("name".into(), None, None, Type::VARCHAR, FieldFormat::Text),
        FieldInfo::new("capacity".into(), None, None, Type::INT8, FieldFormat::Text),
        FieldInfo::new("buffer_after".into(), None, None, Type::INT8, FieldFormat::Text),
    ]
}

fn rules_schema() -> Vec<FieldInfo> {
    vec![
        FieldInfo::new("id".into(), None, None, Type::VARCHAR, FieldFormat::Text),
        FieldInfo::new("resource_id".into(), None, None, Type::VARCHAR, FieldFormat::Text),
        FieldInfo::new("start".into(), None, None, Type::INT8, FieldFormat::Text),
        FieldInfo::new("end".into(), None, None, Type::INT8, FieldFormat::Text),
        FieldInfo::new("blocking".into(), None, None, Type::BOOL, FieldFormat::Text),
    ]
}

fn bookings_schema() -> Vec<FieldInfo> {
    vec![
        FieldInfo::new("id".into(), None, None, Type::VARCHAR, FieldFormat::Text),
        FieldInfo::new("resource_id".into(), None, None, Type::VARCHAR, FieldFormat::Text),
        FieldInfo::new("start".into(), None, None, Type::INT8, FieldFormat::Text),
        FieldInfo::new("end".into(), None, None, Type::INT8, FieldFormat::Text),
        FieldInfo::new("label".into(), None, None, Type::VARCHAR, FieldFormat::Text),
    ]
}

fn holds_schema() -> Vec<FieldInfo> {
    vec![
        FieldInfo::new("id".into(), None, None, Type::VARCHAR, FieldFormat::Text),
        FieldInfo::new("resource_id".into(), None, None, Type::VARCHAR, FieldFormat::Text),
        FieldInfo::new("start".into(), None, None, Type::INT8, FieldFormat::Text),
        FieldInfo::new("end".into(), None, None, Type::INT8, FieldFormat::Text),
        FieldInfo::new("expires_at".into(), None, None, Type::INT8, FieldFormat::Text),
    ]
}

#[async_trait]
impl SimpleQueryHandler for DeltaTHandler {
    async fn do_query<C>(
        &self,
        client: &mut C,
        query: &str,
    ) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<C::Error>,
    {
        let (engine, tenant) = self.resolve_engine(client)?;
        // The simple protocol has no Bind to ask for anything else: its results are always text.
        self.run_statement(&engine, &tenant, query, &Format::UnifiedText).await
    }
}

/// Reject SQL longer than MAX_QUERY_LEN. Enforced at Parse time (QueryParser::parse_sql) so an
/// oversized statement is rejected before count_params materializes its chars and sqlparser runs a
/// full parse, and again on each Execute path. SQLSTATE 54000 = program_limit_exceeded.
fn enforce_query_len(len: usize) -> PgWireResult<()> {
    if len > MAX_QUERY_LEN {
        return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
            "ERROR".into(),
            "54000".into(),
            "query too long".into(),
        ))));
    }
    Ok(())
}

// ── Extended Query Protocol ──────────────────────────────────────

#[derive(Debug)]
pub struct DeltaTQueryParser;

#[async_trait]
impl QueryParser for DeltaTQueryParser {
    type Statement = String;

    async fn parse_sql<C>(
        &self,
        _client: &C,
        sql: &str,
        _types: &[Option<Type>],
    ) -> PgWireResult<String>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        enforce_query_len(sql.len())?;
        // Reject a hostile $N index at Parse time so an over-limit statement is never stored.
        checked_param_count(sql)?;
        Ok(sql.to_string())
    }

    fn get_parameter_types(&self, stmt: &String) -> PgWireResult<Vec<Type>> {
        Ok(vec![Type::VARCHAR; checked_param_count(stmt)?])
    }

    fn get_result_schema(
        &self,
        stmt: &String,
        column_format: Option<&Format>,
    ) -> PgWireResult<Vec<FieldInfo>> {
        // None is a statement Describe: Bind has not happened, and the protocol announces text.
        in_format(schema_for_sql(stmt), column_format.unwrap_or(&Format::UnifiedText))
    }
}

#[async_trait]
impl ExtendedQueryHandler for DeltaTHandler {
    type Statement = String;
    type QueryParser = DeltaTQueryParser;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        self.query_parser.clone()
    }

    async fn do_query<C>(
        &self,
        client: &mut C,
        portal: &Portal<Self::Statement>,
        _max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<C::Error>,
    {
        let (engine, tenant) = self.resolve_engine(client)?;
        let sql = substitute_params(portal);
        let mut responses = self.run_statement(&engine, &tenant, &sql, &portal.result_column_format).await?;
        Ok(responses.remove(0))
    }

    async fn do_describe_statement<C>(
        &self,
        _client: &mut C,
        target: &StoredStatement<Self::Statement>,
    ) -> PgWireResult<DescribeStatementResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<C::Error>,
    {
        let param_types = vec![Type::VARCHAR; checked_param_count(&target.statement)?];
        Ok(DescribeStatementResponse::new(param_types, schema_for_sql(&target.statement)))
    }

    async fn do_describe_portal<C>(
        &self,
        _client: &mut C,
        target: &Portal<Self::Statement>,
    ) -> PgWireResult<DescribePortalResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<C::Error>,
    {
        let schema = in_format(schema_for_sql(&target.statement.statement), &target.result_column_format)?;
        Ok(DescribePortalResponse::new(schema))
    }
}

/// Parse a `$N` placeholder index: the run of ASCII digits starting at `digit_start` in `chars`.
/// Returns the parsed index (None when the run overflows usize, so an untrusted huge run is never
/// fatal) and the position just past the digits.
fn parse_param_index(chars: &[char], digit_start: usize) -> (Option<usize>, usize) {
    let mut j = digit_start;
    while j < chars.len() && chars[j].is_ascii_digit() {
        j += 1;
    }
    let n = chars[digit_start..j]
        .iter()
        .collect::<String>()
        .parse::<usize>()
        .ok();
    (n, j)
}

/// Count the highest $N placeholder, rejecting indices over MAX_PARAMS so the result can safely
/// size a `vec![Type; N]`. SQLSTATE 54000 = program_limit_exceeded, matching enforce_query_len.
fn checked_param_count(sql: &str) -> PgWireResult<usize> {
    let count = count_params(sql);
    if count > MAX_PARAMS {
        return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
            "ERROR".into(),
            "54000".into(),
            format!("parameter index ${count} exceeds the maximum of {MAX_PARAMS}"),
        ))));
    }
    Ok(count)
}

/// Count the highest $N parameter placeholder in the SQL string.
fn count_params(sql: &str) -> usize {
    let chars: Vec<char> = sql.chars().collect();
    let mut max = 0usize;
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '$' && i + 1 < chars.len() && chars[i + 1].is_ascii_digit() {
            let (n, j) = parse_param_index(&chars, i + 1);
            if let Some(n) = n
                && n > max
            {
                max = n;
            }
            i = j;
        } else {
            i += 1;
        }
    }
    max
}

/// Substitute $1, $2, ... placeholders with bound parameter values (text format).
fn substitute_params(portal: &Portal<String>) -> String {
    let sql = portal.statement.statement.to_string();
    let params = &portal.parameters;
    if params.is_empty() {
        return sql;
    }

    // Single left-to-right scan: replace each `$N` token in place. A global str::replace per
    // placeholder could clobber a `$N` sequence that appears *inside* an already-substituted
    // value; scanning once and emitting substituted values verbatim cannot. char-based so
    // multibyte UTF-8 in the SQL (or in values) is preserved.
    let chars: Vec<char> = sql.chars().collect();
    let mut result = String::with_capacity(sql.len());
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '$' && i + 1 < chars.len() && chars[i + 1].is_ascii_digit() {
            // Checked parse via the shared helper: a huge out-of-range index from untrusted input
            // becomes None and is left as a literal, never overflowing usize and panicking the task.
            let (n, j) = parse_param_index(&chars, i + 1);
            if let Some(n) = n
                && n >= 1
                && n <= params.len()
            {
                match &params[n - 1] {
                    Some(bytes) => {
                        let text = String::from_utf8_lossy(bytes);
                        result.push('\'');
                        result.push_str(&text.replace('\'', "''"));
                        result.push('\'');
                    }
                    None => result.push_str("NULL"),
                }
                i = j;
                continue;
            }
        }
        result.push(chars[i]);
        i += 1;
    }

    result
}

// ── Custom connection loop with LISTEN/NOTIFY ────────────────────

/// Forward one resource's broadcast events to the connection's notification channel as pgwire
/// `NotificationResponse`s.
///
/// A `Lagged` error means the subscriber fell behind the bounded broadcast ring and lost some
/// events. It must NOT end the subscription. Ending it would let a transient burst silently kill
/// the live stream forever; instead we keep forwarding subsequent events. The loss itself is sent
/// as a `Lagged` notification: a listener cannot tell a gap from a quiet stream, and one that keeps
/// a running picture (who holds what, which time is free) would otherwise carry on from a state
/// that is already wrong.
///
/// `tx` is the connection's bounded queue to its socket. A client that stops reading fills it, the
/// `send` below waits, this forwarder falls behind the ring, and the client is told `Lagged` once it
/// reads again. That is how a slow reader, not only a starved forwarder, learns about its gap, and
/// why the server's memory per connection stays bounded. Only `Closed` (all senders dropped, e.g.
/// the resource was deleted) ends the forwarder.
async fn forward_resource_events(
    mut rx: tokio::sync::broadcast::Receiver<Notice>,
    tx: mpsc::Sender<NotificationResponse>,
    channel: String,
) {
    use tokio::sync::broadcast::error::RecvError;
    loop {
        let payload = match rx.recv().await {
            Ok(notice) => notice.payload().to_string(),
            Err(RecvError::Lagged(missed)) => {
                metrics::counter!(crate::observability::NOTIFICATIONS_LAGGED_TOTAL)
                    .increment(missed);
                lagged_payload(missed)
            }
            Err(RecvError::Closed) => break,
        };
        if tx
            .send(NotificationResponse::new(0, channel.clone(), payload))
            .await
            .is_err()
        {
            break;
        }
    }
}

/// Single-shared-password entry point; delegates to [`process_connection_with_auth`].
pub async fn process_connection(
    tcp_socket: TcpStream,
    tenant_manager: Arc<TenantManager>,
    password: String,
    tls_acceptor: Option<pgwire::tokio::TlsAcceptor>,
    max_conn_age_ms: u64,
    max_idle_ms: u64,
    slow_query_ms: u64,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    process_connection_with_auth(
        tcp_socket,
        tenant_manager,
        Arc::new(DeltaTAuthSource::new(password)),
        tls_acceptor,
        max_conn_age_ms,
        max_idle_ms,
        slow_query_ms,
    )
    .await
}

pub async fn process_connection_with_auth(
    tcp_socket: TcpStream,
    tenant_manager: Arc<TenantManager>,
    auth_source: Arc<DeltaTAuthSource>,
    tls_acceptor: Option<pgwire::tokio::TlsAcceptor>,
    // Post-auth lifetime guards in ms (0 = disabled). They bound a client that opens a LISTEN and
    // then squats, the only thing that reclaims a connection slot once the global semaphore is
    // full, so they are the real defense against connection-exhaustion DoS.
    max_conn_age_ms: u64,
    max_idle_ms: u64,
    // Statements at or over this many ms are warned about and counted; 0 disables it.
    slow_query_ms: u64,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // 1. Negotiate TLS
    let mut socket: Framed<
        pgwire::tokio::server::MaybeTls,
        pgwire::tokio::server::PgWireMessageServerCodec<String>,
    > = match pgwire::tokio::server::negotiate_tls::<String>(tcp_socket, tls_acceptor).await? {
        Some(s) => s,
        None => return Ok(()),
    };

    // 2. Per-connection channels
    let (subscribe_tx, mut subscribe_rx) = mpsc::unbounded_channel::<SubscriptionCommand>();
    let (notify_tx, mut notify_rx) = mpsc::channel::<NotificationResponse>(NOTIFY_QUEUE_PER_CONNECTION);

    // 3. Per-connection handlers
    let auth_handler = Arc::new(DeltaTStartupHandler::new(auth_source));
    let handler = Arc::new(
        DeltaTHandler::with_subscriptions(tenant_manager.clone(), subscribe_tx)
            .with_slow_query_threshold(slow_query_ms),
    );
    let listening = handler.listening();
    let noop = Arc::new(NoopHandler);

    // 4. Forwarder tasks state
    let mut forwarders: HashMap<Ulid, JoinHandle<()>> = HashMap::new();
    let startup_deadline = tokio::time::sleep(Duration::from_secs(60));
    tokio::pin!(startup_deadline);

    // Post-auth guards. A disabled (0) guard sleeps ~never so its select arm stays inert; an
    // enabled one fires and breaks the loop, running the same forwarder cleanup as any other exit.
    const NEVER: Duration = Duration::from_secs(60 * 60 * 24 * 365 * 30);
    let max_age = if max_conn_age_ms == 0 { NEVER } else { Duration::from_millis(max_conn_age_ms) };
    let idle = if max_idle_ms == 0 { NEVER } else { Duration::from_millis(max_idle_ms) };
    let max_age_deadline = tokio::time::sleep(max_age);
    tokio::pin!(max_age_deadline);
    let idle_deadline = tokio::time::sleep(idle);
    tokio::pin!(idle_deadline);

    // 5. Main loop
    loop {
        let in_startup = matches!(
            socket.state(),
            PgWireConnectionState::AwaitingStartup
                | PgWireConnectionState::AuthenticationInProgress
        );

        if in_startup {
            let msg = tokio::select! {
                _ = &mut startup_deadline => break,
                msg = socket.next() => msg,
            };
            match msg {
                Some(Ok(msg)) => {
                    if let Err(e) = pgwire::tokio::server::process_message(
                        msg,
                        &mut socket,
                        auth_handler.clone(),
                        handler.clone(),
                        handler.clone(),
                        noop.clone(),
                        noop.clone(),
                    )
                    .await
                    {
                        tracing::debug!("startup error: {e}");
                        // AUTH_FAILURES_TOTAL counts any startup failure, not only bad passwords: a
                        // generic PgWireError is not trivially separable into auth-vs-other here, so
                        // the metric stays broad (its doc comment already says "startup/auth").
                        metrics::counter!(crate::observability::AUTH_FAILURES_TOTAL).increment(1);
                        // Send the error, then drop the connection. Looping back would let a client
                        // retry passwords on one TCP connection for the whole startup deadline.
                        let _ = pgwire::tokio::server::process_error(&mut socket, e, false).await;
                        break;
                    }
                }
                _ => break,
            }
        } else {
            enum Action<M, E> {
                Message(Option<Result<M, E>>),
                Subscribe(Option<SubscriptionCommand>),
                Notify(Option<NotificationResponse>),
            }

            let action = tokio::select! {
                _ = &mut max_age_deadline => {
                    tracing::info!("closing connection: max age reached");
                    break;
                }
                _ = &mut idle_deadline => {
                    tracing::info!("closing connection: idle timeout");
                    break;
                }
                msg = socket.next() => Action::Message(msg),
                cmd = subscribe_rx.recv() => Action::Subscribe(cmd),
                notif = notify_rx.recv() => Action::Notify(notif),
            };

            match action {
                Action::Message(Some(Ok(msg))) => {
                    // Client activity resets the idle clock; the max-age clock is never reset.
                    idle_deadline.as_mut().reset(tokio::time::Instant::now() + idle);
                    let is_extended = match socket.state() {
                        PgWireConnectionState::CopyInProgress(ext) => ext,
                        _ => msg.is_extended_query(),
                    };
                    if let Err(e) = pgwire::tokio::server::process_message(
                        msg,
                        &mut socket,
                        auth_handler.clone(),
                        handler.clone(),
                        handler.clone(),
                        noop.clone(),
                        noop.clone(),
                    )
                    .await
                        && pgwire::tokio::server::process_error(
                            &mut socket,
                            e,
                            is_extended,
                        )
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
                Action::Message(_) => break,
                Action::Subscribe(Some(cmd)) => {
                    match cmd {
                        SubscriptionCommand::Subscribe(rid) => {
                            // Prune forwarders whose task already exited (the resource was deleted,
                            // closing the broadcast). Without this a dead entry keeps contains_key
                            // true, so a re-LISTEN silently no-ops. The handler's `listening` set is
                            // deliberately left alone here: LISTEN prunes deleted resources from it
                            // itself, and an id pruned here may be one LISTEN just re-added for a
                            // resource re-created under the same id, which this Subscribe is about to
                            // forward. Forgetting it made `listening` undercount by one, so LISTEN
                            // acknowledged one subscription past the limit that was never forwarded.
                            let forget = |rid: &Ulid| {
                                listening.lock().unwrap_or_else(PoisonError::into_inner).remove(rid);
                            };
                            forwarders.retain(|_, h| !h.is_finished());
                            if forwarders.contains_key(&rid) {
                                continue; // already subscribed
                            }
                            // Resolve the engine to get the notify hub
                            let engine = match handler.resolve_engine(&socket) {
                                Ok((e, _)) => e,
                                Err(_) => {
                                    forget(&rid);
                                    continue;
                                }
                            };
                            // Defense in depth against a delete racing between the LISTEN's
                            // existence check and this Subscribe: never recreate a broadcast channel
                            // for a resource that no longer exists (it would leak, since only delete
                            // reclaims it).
                            if engine.get_resource(&rid).is_none() {
                                forget(&rid);
                                continue;
                            }
                            // Counted the way LISTEN counts `listening`: resources that still exist.
                            // A deleted resource's forwarder is left to finish on its own, since it
                            // may still have the ResourceDeleted notice to deliver, but it no longer
                            // takes a slot. Counting it here and not there acknowledged a LISTEN and
                            // then skipped it, which delivers nothing and says nothing.
                            let live = forwarders.keys().filter(|id| engine.get_resource(id).is_some()).count();
                            if live >= MAX_SUBSCRIPTIONS_PER_CONNECTION {
                                forget(&rid);
                                continue; // LISTEN refuses before this can happen
                            }
                            let rx = engine.notify.subscribe(rid);
                            let tx = notify_tx.clone();
                            let channel = format!("resource_{rid}");
                            forwarders.insert(rid, tokio::spawn(forward_resource_events(rx, tx, channel)));
                        }
                        SubscriptionCommand::Unsubscribe(rid) => {
                            if let Some(handle) = forwarders.remove(&rid) {
                                handle.abort();
                            }
                        }
                        SubscriptionCommand::UnsubscribeAll => {
                            for (_, handle) in forwarders.drain() {
                                handle.abort();
                            }
                        }
                    }
                }
                Action::Subscribe(None) => {}
                Action::Notify(Some(notif)) => {
                    let msg: PgWireBackendMessage =
                        PgWireBackendMessage::NotificationResponse(notif);
                    if SinkExt::send(&mut socket, msg).await.is_err() {
                        break;
                    }
                }
                Action::Notify(None) => {}
            }
        }
    }

    // Cleanup: abort all forwarder tasks
    for (_, handle) in forwarders {
        handle.abort();
    }
    Ok(())
}

/// Result-column schema for a Describe, derived from the parsed SQL rather than scanning the
/// text. This runs at Describe time when `$N` placeholders are still unbound, so the statement
/// cannot be value-parsed into a Command yet; inspecting the AST's target table avoids both
/// that limitation and the false matches a substring scan would make against string literals.
fn schema_for_sql(sql: &str) -> Vec<FieldInfo> {
    use sqlparser::ast::{ObjectNamePart, SetExpr, Statement, TableFactor};
    use sqlparser::dialect::PostgreSqlDialect;
    use sqlparser::parser::Parser;

    let Ok(statements) = Parser::parse_sql(&PostgreSqlDialect {}, sql) else {
        return vec![];
    };
    let Some(Statement::Query(query)) = statements.first() else {
        return vec![];
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return vec![];
    };
    let Some(from) = select.from.first() else {
        return vec![];
    };
    let TableFactor::Table { name, .. } = &from.relation else {
        return vec![];
    };
    let Some(ObjectNamePart::Identifier(table)) = name.0.last() else {
        return vec![];
    };

    // Fold case to match the execution path, which lowercases identifiers (sql.rs), so a Describe
    // of `BOOKINGS` returns the same schema the query will produce.
    match table.value.to_lowercase().as_str() {
        "availability" => {
            // Pick the schema with the exact classifier the executor uses to pick the Command, so
            // the announced column set always matches the rows produced. Only the merged form
            // (resource_id IN (...) AND min_available = N) drops resource_id for the narrower
            // combined schema; per-resource IN and single-resource forms both carry resource_id.
            match crate::sql::availability_shape(select.selection.as_ref()) {
                crate::sql::AvailabilityShape::Merged => multi_availability_schema(),
                _ => availability_schema(),
            }
        }
        "resources" => resources_schema(),
        "rules" => rules_schema(),
        "bookings" => bookings_schema(),
        "holds" => holds_schema(),
        _ => vec![],
    }
}

/// An engine error keeps its typed form until [`DeltaTHandler::execute_command`] has read its
/// kind for the metric labels; everything already wire-shaped (parse, span, protocol) passes
/// through untouched.
enum WireError {
    Engine {
        cause: crate::engine::EngineError,
        /// Present only on a refusal the engine could answer "then when?" for. Boxed because this
        /// rides in an `Err` arm on every command path (`clippy::result_large_err`).
        offer: Option<Box<crate::engine::CounterOffer>>,
        resource_id: Option<Ulid>,
    },
    Pg(PgWireError),
}

impl From<crate::engine::EngineError> for WireError {
    fn from(cause: crate::engine::EngineError) -> Self {
        WireError::Engine {
            cause,
            offer: None,
            resource_id: None,
        }
    }
}

impl From<PgWireError> for WireError {
    fn from(e: PgWireError) -> Self {
        WireError::Pg(e)
    }
}

impl From<WireError> for PgWireError {
    fn from(e: WireError) -> Self {
        match e {
            WireError::Engine {
                cause,
                offer,
                resource_id,
            } => engine_err(cause, offer, resource_id),
            WireError::Pg(e) => e,
        }
    }
}

/// The taxonomy boundary: every engine error crosses the wire exactly once, so this is where
/// ENGINE_ERRORS_TOTAL fires and where the error's own SQLSTATE (retryable 40001 contention
/// vs client mistakes vs server faults) replaces a catch-all code.
/// Records the per-query counter and latency, or skips both when no recorder is installed.
///
/// These are the only labelled calls on the query path. The metrics macros build the label set
/// before consulting the recorder, so leaving them unguarded allocates the tenant label twice per
/// statement even with the exporter switched off. `enabled` is a parameter rather than a direct
/// read so the skip is testable without mutating shared state under a parallel test runner.
fn record_query_metrics(
    label: &'static str,
    status: &'static str,
    kind: &'static str,
    tenant: &str,
    elapsed: std::time::Duration,
    enabled: bool,
) {
    if !enabled {
        return;
    }
    metrics::counter!(crate::observability::QUERIES_TOTAL, "command" => label, "status" => status, "kind" => kind, "tenant" => tenant.to_string())
        .increment(1);
    metrics::histogram!(crate::observability::QUERY_DURATION_SECONDS, "command" => label, "tenant" => tenant.to_string())
        .record(elapsed.as_secs_f64());
}

/// The machine-readable half of a refusal, carried in the standard PostgreSQL DETAIL field.
///
/// DETAIL rather than a protocol extension: `psql` prints it as an ordinary `DETAIL:` line and
/// every driver already surfaces it (postgres.js maps wire field `D` to `err.detail`), so this
/// stays inside the promise that any Postgres client can connect.
#[derive(serde::Serialize)]
struct SpanJson {
    start: crate::model::Ms,
    end: crate::model::Ms,
}

#[derive(serde::Serialize)]
struct RefusalDetail<'a> {
    /// Payload contract version. A client that does not recognise it must ignore the body.
    deltat: u8,
    kind: &'a str,
    sqlstate: &'a str,
    /// Whether retrying the SAME span could succeed. False when the calendar is closed then, which
    /// carries alternatives precisely because the original span will never work.
    retry_same_span: bool,
    /// Always false, and stated rather than implied. A reader that skipped straight to
    /// `alternatives` must not be able to conclude something was set aside for them.
    reserved: bool,
    as_of: crate::model::Ms,
    #[serde(skip_serializing_if = "Option::is_none")]
    resource_id: Option<String>,
    requested: SpanJson,
    /// `"unscheduled"` means the resource publishes no opening hours, so there were no windows to
    /// enumerate. It does not mean the calendar is full.
    schedule: &'a str,
    /// `"hold"` or `"booking"`: what takes up the requested span. Absent when nothing does and when
    /// the calendar is closed then. An addition to version 1, so a client must treat it as optional.
    #[serde(skip_serializing_if = "Option::is_none")]
    blocked_by: Option<&'a str>,
    alternatives: Vec<SpanJson>,
}

/// Carry a `Refused` across the wire boundary with the resource it concerned.
fn refused(r: crate::engine::Refused, resource_id: Ulid) -> WireError {
    WireError::Engine {
        cause: r.error,
        offer: r.offer,
        resource_id: Some(resource_id),
    }
}

/// A commit statement addresses holds, not a resource, and resolving one would be a second lookup
/// purely to decorate an error, so the DETAIL body omits the field rather than carrying a guess.
fn refused_commit(r: crate::engine::Refused) -> WireError {
    WireError::Engine {
        cause: r.error,
        offer: r.offer,
        resource_id: None,
    }
}

fn engine_err(
    e: crate::engine::EngineError,
    offer: Option<Box<crate::engine::CounterOffer>>,
    resource_id: Option<Ulid>,
) -> PgWireError {
    metrics::counter!(crate::observability::ENGINE_ERRORS_TOTAL, "kind" => e.kind()).increment(1);
    let mut info = ErrorInfo::new("ERROR".into(), e.sqlstate().into(), e.to_string());

    // Nothing to say means nothing on the wire. A refusal by a booking on a scheduled resource with
    // no free span emits no DETAIL at all, so absence is already a legal state that every client and
    // every kernel version has to tolerate. That is what makes the kill switch and version skew safe.
    if let Some(offer) = offer.filter(|o| o.has_content()) {
        let detail = RefusalDetail {
            deltat: 1,
            kind: e.kind(),
            sqlstate: e.sqlstate(),
            retry_same_span: offer.open,
            reserved: false,
            as_of: offer.as_of,
            resource_id: resource_id.map(|r| r.to_string()),
            requested: SpanJson {
                start: offer.requested.start,
                end: offer.requested.end,
            },
            schedule: if offer.unscheduled { "unscheduled" } else { "known" },
            blocked_by: offer.blocked_by.map(Blocker::label),
            alternatives: offer
                .alternatives
                .iter()
                .map(|s| SpanJson { start: s.start, end: s.end })
                .collect(),
        };
        // serde_json, never format!: a NUL byte from an untrusted label would truncate the
        // C-string field on the wire and misparse every field after it.
        if let Ok(json) = serde_json::to_string(&detail) {
            let n = offer.alternatives.len();
            info.hint = Some(if n == 0 && !offer.unscheduled {
                "Nothing was found free in the days after that time, but a hold is in the way of it. \
                 The time may open again when that hold ends."
                    .to_string()
            } else if n == 0 {
                "This calendar publishes no opening hours, so there are no windows to list. \
                 It still accepts bookings; pick a time and place a hold."
                    .to_string()
            } else {
                format!(
                    "{n} alternative span(s) in DETAIL (deltat v1). None is reserved; \
                     place a hold to keep one."
                )
            });
            info.detail = Some(json);
        }
    }

    PgWireError::UserError(Box::new(info))
}

/// Logs the command label, never the statement text: query text can carry customer
/// identifiers, and nothing else in this file logs it either.
fn record_slow_query(command: &'static str, tenant: &str, elapsed: Duration, threshold_ms: u64) {
    let elapsed_ms = elapsed.as_millis() as u64;
    if threshold_ms == 0 || elapsed_ms < threshold_ms {
        return;
    }
    tracing::warn!(command, tenant, elapsed_ms, threshold_ms, "slow query");
    metrics::counter!(crate::observability::SLOW_QUERIES_TOTAL, "command" => command).increment(1);
}

/// `INSERT 0 <rows>`. The 0 is where Postgres once sent the new row's oid; it now always sends 0,
/// and libpq clients such as psql reject an INSERT tag without it.
fn insert_tag(rows: usize) -> Tag {
    Tag::new("INSERT").with_oid(0).with_rows(rows)
}

/// Reject an invalid time range from untrusted SQL input cleanly, instead of letting
/// `Span::new` panic the connection task (SQLSTATE 22007 = invalid_datetime_format).
fn span_err(msg: &'static str) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".into(),
        "22007".into(),
        msg.into(),
    )))
}

fn tenant_err(e: std::io::Error) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".into(),
        "08006".into(),
        format!("tenant error: {e}"),
    )))
}

fn sql_err(e: crate::sql::SqlError) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".into(),
        "42601".into(),
        e.to_string(),
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use pgwire::messages::response::CommandComplete;

    // ── forward_resource_events ──────────────────────────────────

    #[tokio::test]
    async fn forwarder_survives_broadcast_lag() {
        use tokio::sync::broadcast;
        // A cap-1 ring lets us force a Lagged deterministically: the receiver is subscribed at
        // channel() time, then three sends overflow the ring before the forwarder drains, leaving
        // it two behind. The old `while let Ok(..)` ended the task on that Lagged and dropped the
        // stream forever; the fix continues and still forwards the surviving event.
        let (btx, brx) = broadcast::channel::<Notice>(1);
        let (mtx, mut mrx) = mpsc::channel(16);
        let mk = || {
            Notice::of(&Event::BookingConfirmed {
                id: Ulid::new(),
                resource_id: Ulid::new(),
                span: Span::new(1000, 2000),
                label: None,
            })
        };
        btx.send(mk()).unwrap();
        btx.send(mk()).unwrap();
        let survivor = mk();
        btx.send(survivor.clone()).unwrap(); // receiver now 2 behind a cap-1 ring → next recv() is Lagged

        tokio::spawn(forward_resource_events(brx, mtx, "resource_x".into()));

        // The gap is announced, not swallowed: a listener keeping a running picture must learn
        // that it is stale. The old behavior only counted it in a metric.
        let gap = tokio::time::timeout(Duration::from_secs(1), mrx.recv())
            .await
            .expect("forwarder must not hang")
            .expect("forwarder must survive a broadcast Lagged");
        assert_eq!(gap.payload, lagged_payload(2));
        let after = tokio::time::timeout(Duration::from_secs(1), mrx.recv())
            .await
            .expect("forwarder must not hang")
            .expect("and keep forwarding after it");
        assert_eq!(after.payload, *survivor.payload());
    }

    #[tokio::test]
    async fn a_client_that_stops_reading_is_bounded_and_told_what_it_missed() {
        use tokio::sync::broadcast;
        // The slow-reader case the ring alone never catches: the forwarder drains the ring into the
        // connection's queue, so with an unbounded queue a client that stops reading grows server
        // memory and never lags. With a bounded queue the forwarder waits, falls behind the ring,
        // and the client hears Lagged once it reads again.
        const RING: usize = 4;
        const QUEUE: usize = 2;
        const SENT: usize = 20;
        let (btx, brx) = broadcast::channel::<Notice>(RING);
        let (mtx, mut mrx) = mpsc::channel(QUEUE);
        tokio::spawn(forward_resource_events(brx, mtx, "resource_x".into()));

        let rid = Ulid::new();
        let sent: Vec<Notice> = (0..SENT)
            .map(|i| {
                let start = 1000 + i as i64 * 1000;
                Notice::of(&Event::HoldPlaced { id: Ulid::new(), resource_id: rid, span: Span::new(start, start + 500), expires_at: 1 })
            })
            .collect();
        for notice in &sent {
            let _ = btx.send(notice.clone());
            tokio::task::yield_now().await; // let the forwarder run, as a live server would
        }

        // The client reads only now. The queue held at most QUEUE, so the server never buffered
        // more than QUEUE + RING notifications for it.
        let mut got = Vec::new();
        while let Ok(Some(n)) = tokio::time::timeout(Duration::from_millis(200), mrx.recv()).await {
            got.push(n.payload);
        }
        let lagged: Vec<u64> = got
            .iter()
            .filter_map(|p| serde_json::from_str::<serde_json::Value>(p).ok()?["Lagged"]["missed"].as_u64())
            .collect();
        let delivered = got.len() - lagged.len();
        assert!(!lagged.is_empty(), "a reader that fell behind must be told: {got:?}");
        assert_eq!(delivered as u64 + lagged.iter().sum::<u64>(), SENT as u64, "every notice is either delivered or counted as missed");
        assert_eq!(got.last().map(|p| p.as_str()), Some(&*sent[SENT - 1].payload()), "the newest change still arrives");
    }

    // ── enforce_query_len ────────────────────────────────────────

    #[test]
    fn enforce_query_len_bounds_at_limit() {
        // At the limit is accepted; one byte over is rejected. This guard runs at Parse time so an
        // oversized statement never reaches count_params or a full sqlparser parse.
        assert!(enforce_query_len(MAX_QUERY_LEN).is_ok());
        assert!(enforce_query_len(MAX_QUERY_LEN + 1).is_err());
    }

    // ── count_params ─────────────────────────────────────────────

    #[test]
    fn count_params_none() {
        assert_eq!(count_params("SELECT * FROM resources"), 0);
    }

    #[test]
    fn count_params_single() {
        assert_eq!(count_params("SELECT * FROM resources WHERE id = $1"), 1);
    }

    #[test]
    fn count_params_multiple() {
        assert_eq!(
            count_params("INSERT INTO rules (id, resource_id, start, \"end\", blocking) VALUES ($1, $2, $3, $4, $5)"),
            5
        );
    }

    #[test]
    fn count_params_out_of_order() {
        assert_eq!(count_params("SELECT $3, $1, $2"), 3);
    }

    #[test]
    fn count_params_double_digit() {
        assert_eq!(count_params("SELECT $10, $1"), 10);
    }

    #[test]
    fn count_params_dollar_no_digit() {
        // "$" followed by non-digit should not count
        assert_eq!(count_params("SELECT $foo"), 0);
    }

    // ── checked_param_count / MAX_PARAMS ─────────────────────────

    #[test]
    fn checked_param_count_rejects_over_limit_index() {
        // A ~20-byte statement must never size an allocation from its raw $N index: an index over
        // MAX_PARAMS is rejected with an error, not fed to vec![Type; N].
        assert!(checked_param_count("SELECT $9999999999").is_err());
        assert!(checked_param_count(&format!("SELECT ${}", MAX_PARAMS + 1)).is_err());
    }

    #[test]
    fn checked_param_count_accepts_at_limit() {
        assert_eq!(checked_param_count(&format!("SELECT ${MAX_PARAMS}")).unwrap(), MAX_PARAMS);
        assert_eq!(checked_param_count("SELECT $1, $2").unwrap(), 2);
    }

    #[test]
    fn get_parameter_types_rejects_over_limit_index() {
        let parser = DeltaTQueryParser;
        assert!(parser.get_parameter_types(&"SELECT $70000".to_string()).is_err());
    }

    // ── schema_for_sql ───────────────────────────────────────────

    #[test]
    fn schema_for_select_availability() {
        let schema = schema_for_sql("SELECT * FROM availability WHERE resource_id = $1");
        assert_eq!(schema.len(), 3);
        assert_eq!(schema[0].name(), "resource_id");
    }

    #[test]
    fn schema_for_select_multi_availability() {
        // Merged form (min_available) drops resource_id → just start, end.
        let merged = schema_for_sql(
            "SELECT * FROM availability WHERE resource_id IN ($1, $2) AND min_available = $3",
        );
        assert_eq!(merged.len(), 2);
        assert_eq!(merged[0].name(), "start");
        // Per-resource form (no min_available) keeps resource_id so the caller can regroup.
        let per_resource =
            schema_for_sql("SELECT * FROM availability WHERE resource_id IN ($1, $2)");
        assert_eq!(per_resource.len(), 3);
        assert_eq!(per_resource[0].name(), "resource_id");
    }

    /// The number of result columns the executor will actually emit for an availability Command.
    fn executed_availability_width(cmd: &Command) -> usize {
        match cmd {
            // Merged across the set: rows are (start, end) only.
            Command::SelectMultiAvailability { .. } => 2,
            // Per-resource and single: rows carry resource_id too.
            Command::SelectAvailability { .. } | Command::SelectAvailabilityMulti { .. } => 3,
            other => panic!("not an availability command: {other:?}"),
        }
    }

    #[test]
    fn describe_schema_width_matches_executed_row_width() {
        // The merged schema (start, end) is announced ONLY for the exact form the executor routes
        // as merged: `resource_id IN (...) AND min_available = N`. Every other syntactic form must
        // announce the per-resource schema (resource_id, start, end), because that is what the
        // executor produces. A divergence here is a wire protocol break: the client reads a
        // RowDescription with N columns and then DataRows with a different column count.
        //
        // Each case pairs the placeholder SQL a client Describes with the value-bound SQL it later
        // Executes; the asserted invariant is schema_for_sql(describe) == executed row width.
        let cases = [
            // canonical merged form → 2 cols
            (
                "SELECT * FROM availability WHERE resource_id IN ($1, $2) AND min_available = $3 AND start >= $4 AND \"end\" <= $5",
                "SELECT * FROM availability WHERE resource_id IN ('01ARZ3NDEKTSV4RRFFQ69G5FAV', '01ARZ3NDEKTSV4RRFFQ69G5FAW') AND min_available = 2 AND start >= 0 AND \"end\" <= 100",
            ),
            // plain per-resource IN, no min_available → 3 cols
            (
                "SELECT * FROM availability WHERE resource_id IN ($1, $2) AND start >= $3 AND \"end\" <= $4",
                "SELECT * FROM availability WHERE resource_id IN ('01ARZ3NDEKTSV4RRFFQ69G5FAV', '01ARZ3NDEKTSV4RRFFQ69G5FAW') AND start >= 0 AND \"end\" <= 100",
            ),
            // single resource → 3 cols
            (
                "SELECT * FROM availability WHERE resource_id = $1 AND start >= $2 AND \"end\" <= $3",
                "SELECT * FROM availability WHERE resource_id = '01ARZ3NDEKTSV4RRFFQ69G5FAV' AND start >= 0 AND \"end\" <= 100",
            ),
        ];
        for (describe_sql, execute_sql) in cases {
            let announced = schema_for_sql(describe_sql).len();
            let cmd = sql::parse_sql(execute_sql).expect("execute SQL parses");
            let produced = executed_availability_width(&cmd);
            assert_eq!(
                announced, produced,
                "Describe announced {announced} cols but executor produces {produced} for: {describe_sql}",
            );
        }

        // The forms this test used to cover as "routes per-resource" are now refused outright,
        // because routing them per-resource meant silently discarding the min_available the caller
        // asked for. A refusal carries no DataRows, so the width invariant above cannot be
        // violated by them; what matters is that they never reach the executor at all.
        for execute_sql in [
            "SELECT * FROM availability WHERE resource_id IN ('01ARZ3NDEKTSV4RRFFQ69G5FAV', '01ARZ3NDEKTSV4RRFFQ69G5FAW') AND min_available > 1 AND start >= 0 AND \"end\" <= 100",
            "SELECT * FROM availability WHERE resource_id IN ('01ARZ3NDEKTSV4RRFFQ69G5FAV', '01ARZ3NDEKTSV4RRFFQ69G5FAW') AND min_available >= 1 AND start >= 0 AND \"end\" <= 100",
            "SELECT * FROM availability WHERE resource_id IN ('01ARZ3NDEKTSV4RRFFQ69G5FAV', '01ARZ3NDEKTSV4RRFFQ69G5FAW') AND 2 = min_available AND start >= 0 AND \"end\" <= 100",
        ] {
            assert!(
                sql::parse_sql(execute_sql).is_err(),
                "a min_available form the engine cannot honour must be refused: {execute_sql}",
            );
        }
    }

    #[test]
    fn result_schema_follows_the_format_bind_asked_for() {
        use FieldFormat::{Binary, Text};
        let formats = |sql: &str, format: Option<Format>| {
            DeltaTQueryParser
                .get_result_schema(&sql.to_string(), format.as_ref())
                .map(|schema| schema.iter().map(FieldInfo::format).collect::<Vec<_>>())
        };
        let rules = "SELECT * FROM rules WHERE resource_id = $1";

        assert_eq!(formats(rules, None).unwrap(), [Text; 5], "a statement Describe precedes Bind");
        assert_eq!(formats(rules, Some(Format::UnifiedText)).unwrap(), [Text; 5]);
        assert_eq!(formats(rules, Some(Format::UnifiedBinary)).unwrap(), [Binary; 5]);
        assert_eq!(
            formats(rules, Some(Format::Individual(vec![0, 0, 1, 1, 0]))).unwrap(),
            [Text, Text, Binary, Binary, Text]
        );

        // Fewer codes than columns is a client error, never a panic of its connection.
        let Err(PgWireError::UserError(info)) = formats(rules, Some(Format::Individual(vec![1, 1]))) else {
            panic!("a short format list must be refused");
        };
        assert_eq!(info.code, "08P01");

        // A write returns no columns, so there is nothing for the codes to be short of.
        let delete = "DELETE FROM bookings WHERE id = $1";
        assert_eq!(formats(delete, Some(Format::Individual(vec![1, 1]))).unwrap(), []);
    }

    #[test]
    fn schema_for_select_resources() {
        let schema = schema_for_sql("SELECT * FROM resources");
        assert_eq!(schema.len(), 5);
        assert_eq!(schema[0].name(), "id");
        assert_eq!(schema[2].name(), "name");
    }

    #[test]
    fn schema_for_select_rules() {
        let schema = schema_for_sql("SELECT * FROM rules WHERE resource_id = $1");
        assert_eq!(schema.len(), 5);
        assert_eq!(schema[4].name(), "blocking");
    }

    #[test]
    fn schema_for_select_bookings() {
        let schema = schema_for_sql("SELECT * FROM bookings WHERE resource_id = $1");
        assert_eq!(schema.len(), 5);
        assert_eq!(schema[4].name(), "label");
    }

    #[test]
    fn schema_for_select_holds() {
        let schema = schema_for_sql("SELECT * FROM holds WHERE resource_id = $1");
        assert_eq!(schema.len(), 5);
        assert_eq!(schema[4].name(), "expires_at");
    }

    #[test]
    fn schema_for_select_is_case_insensitive() {
        // The execution path lowercases identifiers, so a Describe of a mixed or upper-case table
        // must return the same schema the query will produce, not an empty one.
        let single = schema_for_sql("SELECT * FROM BOOKINGS WHERE resource_id = $1");
        assert_eq!(single.len(), 5);
        assert_eq!(single[4].name(), "label");

        let multi = schema_for_sql(
            "SELECT * FROM Availability WHERE resource_id IN ($1, $2) AND min_available = $3",
        );
        assert_eq!(multi.len(), 2);
    }

    #[test]
    fn parse_param_index_handles_overflow_and_normal_runs() {
        // A digit run that overflows usize must yield None, never panic the connection task.
        let overflow: Vec<char> = "$99999999999999999999".chars().collect();
        let (n, end) = parse_param_index(&overflow, 1);
        assert_eq!(n, None::<usize>);
        assert_eq!(end, overflow.len());

        let normal: Vec<char> = "$12 rest".chars().collect();
        let (n, end) = parse_param_index(&normal, 1);
        assert_eq!(n, Some(12));
        assert_eq!(end, 3);
    }

    #[test]
    fn count_params_ignores_overflowing_placeholder() {
        assert_eq!(count_params("SELECT 1"), 0);
        assert_eq!(count_params("WHERE a = $1 AND b = $3 AND c = $2"), 3);
        // An out-of-range run is not a valid index, so it must not inflate the count or panic.
        assert_eq!(count_params("WHERE id = $1 OR id = $99999999999999999999"), 1);
    }

    #[test]
    fn count_params_never_panics_on_arbitrary_input() {
        use proptest::prelude::*;
        proptest!(ProptestConfig::with_cases(2000), |(s in r"[\$0-9A-Za-z ]{0,48}")| {
            let _ = count_params(&s);
        });
    }

    #[test]
    fn schema_for_insert_returns_empty() {
        let schema = schema_for_sql("INSERT INTO resources (id) VALUES ($1)");
        assert!(schema.is_empty());
    }

    #[test]
    fn schema_for_delete_returns_empty() {
        let schema = schema_for_sql("DELETE FROM resources WHERE id = $1");
        assert!(schema.is_empty());
    }

    // ── substitute_params ────────────────────────────────────────

    fn make_portal(sql: &str, params: Vec<Option<bytes::Bytes>>) -> Portal<String> {
        let stored = Arc::new(StoredStatement::new(
            String::new(),
            sql.to_string(),
            vec![None; params.len()],
        ));
        let mut portal = Portal::<String>::default();
        portal.statement = stored;
        portal.parameters = params;
        portal
    }

    #[test]
    fn substitute_basic() {
        let portal = make_portal(
            "SELECT * FROM resources WHERE id = $1",
            vec![Some(bytes::Bytes::from_static(b"01ARZ3NDEKTSV4RRFFQ69G5FAV"))],
        );
        let result = substitute_params(&portal);
        assert_eq!(
            result,
            "SELECT * FROM resources WHERE id = '01ARZ3NDEKTSV4RRFFQ69G5FAV'"
        );
    }

    #[test]
    fn substitute_null_param() {
        let portal = make_portal(
            "INSERT INTO resources (id, parent_id) VALUES ($1, $2)",
            vec![
                Some(bytes::Bytes::from_static(b"01ARZ3NDEKTSV4RRFFQ69G5FAV")),
                None,
            ],
        );
        let result = substitute_params(&portal);
        assert!(result.contains("NULL"));
        assert!(result.contains("'01ARZ3NDEKTSV4RRFFQ69G5FAV'"));
    }

    #[test]
    fn substitute_escapes_quotes() {
        let portal = make_portal(
            "INSERT INTO resources (id, parent_id, name) VALUES ($1, NULL, $2)",
            vec![
                Some(bytes::Bytes::from_static(b"01ARZ3NDEKTSV4RRFFQ69G5FAV")),
                Some(bytes::Bytes::from_static(b"O'Brien's Room")),
            ],
        );
        let result = substitute_params(&portal);
        assert!(result.contains("'O''Brien''s Room'"));
    }

    #[test]
    fn substitute_multiple_params() {
        let portal = make_portal(
            "INSERT INTO rules (id, resource_id, start, \"end\", blocking) VALUES ($1, $2, $3, $4, $5)",
            vec![
                Some(bytes::Bytes::from_static(b"RULE_ID")),
                Some(bytes::Bytes::from_static(b"RES_ID")),
                Some(bytes::Bytes::from_static(b"1000")),
                Some(bytes::Bytes::from_static(b"2000")),
                Some(bytes::Bytes::from_static(b"false")),
            ],
        );
        let result = substitute_params(&portal);
        assert!(result.contains("'RULE_ID'"));
        assert!(result.contains("'RES_ID'"));
        assert!(result.contains("'1000'"));
        assert!(result.contains("'2000'"));
        assert!(result.contains("'false'"));
    }

    // ── parse_channel_resource_id ───────────────────────────────

    #[test]
    fn parse_channel_valid() {
        let ulid = Ulid::new();
        let channel = format!("resource_{ulid}");
        let result = DeltaTHandler::parse_channel_resource_id(&channel).unwrap();
        assert_eq!(result, ulid);
    }

    #[test]
    fn parse_channel_missing_prefix() {
        let result = DeltaTHandler::parse_channel_resource_id("foobar_01ARZ3NDEKTSV4RRFFQ69G5FAV");
        assert!(result.is_err());
        let err = format!("{}", result.unwrap_err());
        assert!(err.contains("invalid channel"));
    }

    #[test]
    fn parse_channel_bad_ulid() {
        let result = DeltaTHandler::parse_channel_resource_id("resource_notaulid");
        assert!(result.is_err());
        let err = format!("{}", result.unwrap_err());
        assert!(err.contains("bad ULID"));
    }

    #[test]
    fn parse_channel_empty_after_prefix() {
        let result = DeltaTHandler::parse_channel_resource_id("resource_");
        assert!(result.is_err());
    }

    // ── execute_command: Listen / Unlisten / UnlistenAll ─────────

    use crate::notify::NotifyHub;
    use std::path::PathBuf;

    fn test_wal_path(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join("deltat_test_wire");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(name);
        let _ = std::fs::remove_file(&path);
        path
    }

    /// Direct-command shim for tests that build a Command by hand; the protocol paths reach
    /// execute_command through run_statement, which opens the clock itself.
    async fn exec(
        handler: &DeltaTHandler,
        engine: &Engine,
        cmd: Command,
    ) -> PgWireResult<Vec<Response>> {
        handler.execute_command(engine, "test", cmd, &Format::UnifiedText, std::time::Instant::now()).await
    }

    fn setup_handler_with_subs() -> (
        DeltaTHandler,
        mpsc::UnboundedReceiver<SubscriptionCommand>,
        Arc<Engine>,
    ) {
        let notify = Arc::new(NotifyHub::new());
        let path = test_wal_path(&format!("wire_{}.wal", Ulid::new()));
        let engine = Arc::new(Engine::new(path, notify).unwrap());

        let tm = Arc::new(TenantManager::new(
            std::env::temp_dir().join("deltat_test_wire_tm"),
            1000,
            604_800_000,
        ));

        let (tx, rx) = mpsc::unbounded_channel();
        let handler = DeltaTHandler::with_subscriptions(tm, tx);
        (handler, rx, engine)
    }

    #[tokio::test]
    async fn execute_listen_sends_subscribe() {
        let (handler, mut rx, engine) = setup_handler_with_subs();
        let rid = Ulid::new();
        engine.create_resource(rid, None, None, 1, None).await.unwrap();
        let channel = format!("resource_{rid}");
        let cmd = Command::Listen { channel };
        let responses = exec(&handler, &engine, cmd).await.unwrap();
        assert_eq!(responses.len(), 1);

        let sub_cmd = rx.try_recv().unwrap();
        match sub_cmd {
            SubscriptionCommand::Subscribe(id) => assert_eq!(id, rid),
            _ => panic!("expected Subscribe"),
        }
    }

    #[tokio::test]
    async fn execute_listen_nonexistent_resource_errors() {
        // A LISTEN on a resource that does not exist must be rejected, not silently subscribed:
        // subscribing would create a NotifyHub ring buffer that is reclaimed only on delete, so
        // bogus-id LISTENs would leak tenant memory without bound.
        let (handler, mut rx, engine) = setup_handler_with_subs();
        let rid = Ulid::new(); // never created
        let cmd = Command::Listen { channel: format!("resource_{rid}") };
        let result = exec(&handler, &engine, cmd).await;
        assert!(result.is_err());
        // And no Subscribe command was queued for the forwarder loop.
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn execute_listen_invalid_channel() {
        let (handler, _rx, engine) = setup_handler_with_subs();
        let cmd = Command::Listen {
            channel: "bad_channel".into(),
        };
        let result = exec(&handler, &engine, cmd).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn execute_listen_without_subscribe_tx() {
        let tm = Arc::new(TenantManager::new(
            std::env::temp_dir().join("deltat_test_wire_no_sub"),
            1000,
            604_800_000,
        ));
        let handler = DeltaTHandler::new(tm);

        let notify = Arc::new(NotifyHub::new());
        let path = test_wal_path(&format!("wire_nosub_{}.wal", Ulid::new()));
        let engine = Arc::new(Engine::new(path, notify).unwrap());

        let rid = Ulid::new();
        engine.create_resource(rid, None, None, 1, None).await.unwrap();
        let channel = format!("resource_{rid}");
        let cmd = Command::Listen { channel };
        let responses = exec(&handler, &engine, cmd).await.unwrap();
        assert_eq!(responses.len(), 1);
        // No subscribe_tx, so no command sent, just returns LISTEN tag
    }

    #[tokio::test]
    async fn execute_unlisten_sends_unsubscribe() {
        let (handler, mut rx, engine) = setup_handler_with_subs();
        let rid = Ulid::new();
        let channel = format!("resource_{rid}");
        let cmd = Command::Unlisten { channel };
        let responses = exec(&handler, &engine, cmd).await.unwrap();
        assert_eq!(responses.len(), 1);

        let sub_cmd = rx.try_recv().unwrap();
        match sub_cmd {
            SubscriptionCommand::Unsubscribe(id) => assert_eq!(id, rid),
            _ => panic!("expected Unsubscribe"),
        }
    }

    #[tokio::test]
    async fn execute_unlisten_all_sends_command() {
        let (handler, mut rx, engine) = setup_handler_with_subs();
        let cmd = Command::UnlistenAll;
        let responses = exec(&handler, &engine, cmd).await.unwrap();
        assert_eq!(responses.len(), 1);

        let sub_cmd = rx.try_recv().unwrap();
        assert!(matches!(sub_cmd, SubscriptionCommand::UnsubscribeAll));
    }

    // ── command tags ─────────────────────────────────────────────

    #[tokio::test]
    async fn write_replies_carry_the_command_tags_postgres_sends() {
        // Compared as the string that goes on the wire: libpq parses it and rejects an INSERT tag
        // without the oid field, while tokio-postgres reads only the last word and hides the
        // difference.
        let (handler, _rx, engine) = setup_handler_with_subs();
        let [room, ruled, r3, h1, h2, h3, h4, b1, b2, b3, b4, b5, b6, u1, u2, u3] =
            std::array::from_fn(|_| Ulid::new());
        let expires = crate::clock::now_ms() + 60_000;

        let cases = [
            (format!("INSERT INTO resources (id) VALUES ('{room}')"), "INSERT 0 1"),
            (format!("INSERT INTO resources (id) VALUES ('{ruled}'), ('{r3}')"), "INSERT 0 2"),
            (
                format!(r#"INSERT INTO rules (id, resource_id, start, "end", blocking) VALUES ('{u1}', '{ruled}', 0, 1000, false)"#),
                "INSERT 0 1",
            ),
            (
                format!(
                    r#"INSERT INTO rules (id, resource_id, start, "end", blocking) VALUES ('{u2}', '{ruled}', 2000, 3000, false), ('{u3}', '{ruled}', 4000, 5000, false)"#
                ),
                "INSERT 0 2",
            ),
            (
                format!(r#"INSERT INTO holds (id, resource_id, start, "end", expires_at) VALUES ('{h1}', '{room}', 1000, 2000, {expires})"#),
                "INSERT 0 1",
            ),
            (
                format!(
                    r#"INSERT INTO holds (id, resource_id, start, "end", expires_at) VALUES ('{h2}', '{room}', 2000, 3000, {expires}), ('{h3}', '{room}', 3000, 4000, {expires}), ('{h4}', '{room}', 4000, 5000, {expires})"#
                ),
                "INSERT 0 3",
            ),
            (
                format!(r#"INSERT INTO bookings (id, resource_id, start, "end") VALUES ('{b1}', '{room}', 5000, 6000)"#),
                "INSERT 0 1",
            ),
            (
                format!(
                    r#"INSERT INTO bookings (id, resource_id, start, "end") VALUES ('{b2}', '{room}', 6000, 7000), ('{b3}', '{room}', 7000, 8000)"#
                ),
                "INSERT 0 2",
            ),
            (
                format!("INSERT INTO bookings (id, hold_id) VALUES ('{b4}', '{h1}'), ('{b5}', '{h2}')"),
                "INSERT 0 2",
            ),
            // Only INSERT has the oid field.
            (format!("UPDATE holds SET booking_id = '{b6}' WHERE id = '{h3}'"), "UPDATE 1"),
            (format!("DELETE FROM holds WHERE id = '{h4}'"), "DELETE 1"),
        ];

        let mut sent = Vec::new();
        for (sql, _) in &cases {
            let mut responses = handler.run_statement(&engine, "test", sql, &Format::UnifiedText).await.unwrap();
            match responses.pop() {
                Some(Response::Execution(tag)) => sent.push((sql.clone(), CommandComplete::from(tag).tag)),
                other => panic!("expected Execution for {sql}, got {other:?}"),
            }
        }
        assert_eq!(sent, cases.map(|(sql, tag)| (sql, tag.to_string())));
    }

    // ── execute_command: CommitHold ──────────────────────────────

    #[tokio::test]
    async fn execute_commit_hold_converts_hold_to_booking() {
        let (handler, _rx, engine) = setup_handler_with_subs();
        let rid = Ulid::new();
        engine.create_resource(rid, None, None, 1, None).await.unwrap();

        let hid = Ulid::new();
        let expires = crate::clock::now_ms() + 60_000;
        let insert = format!(
            r#"INSERT INTO holds (id, resource_id, start, "end", expires_at) VALUES ('{hid}', '{rid}', 1000, 2000, {expires})"#
        );
        handler.run_statement(&engine, "test", &insert, &Format::UnifiedText).await.unwrap();

        let bid = Ulid::new();
        let commit = format!("UPDATE holds SET booking_id = '{bid}', label = 'picnic' WHERE id = '{hid}'");
        let responses = handler.run_statement(&engine, "test", &commit, &Format::UnifiedText).await.unwrap();
        assert_eq!(responses.len(), 1);
        match &responses[0] {
            Response::Execution(tag) => assert_eq!(tag, &Tag::new("UPDATE").with_rows(1)),
            other => panic!("expected Execution, got {other:?}"),
        }

        assert!(engine.get_holds(rid, &[]).await.unwrap().is_empty());
        let bookings = engine.get_bookings(rid, &[]).await.unwrap();
        assert_eq!(bookings.len(), 1);
        assert_eq!(bookings[0].id, bid);
        assert_eq!(bookings[0].start, 1000);
        assert_eq!(bookings[0].end, 2000);
        assert_eq!(bookings[0].label.as_deref(), Some("picnic"));
    }

    #[tokio::test]
    async fn execute_commit_hold_unknown_hold_errors() {
        let (handler, _rx, engine) = setup_handler_with_subs();
        let commit = format!(
            "UPDATE holds SET booking_id = '{}' WHERE id = '{}'",
            Ulid::new(),
            Ulid::new()
        );
        let result = handler.run_statement(&engine, "test", &commit, &Format::UnifiedText).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn commit_hold_over_wire_wins_the_span_against_concurrent_bookers() {
        // The reason CommitHold exists (AVAIL-07): converting a hold to a booking must never open
        // a window a competing booker can steal. Race the SQL commit against 7 concurrent
        // INSERT INTO bookings on the held span of a capacity-1 resource: the commit must always
        // win and every competitor must get a clean conflict error.
        let (handler, _rx, engine) = setup_handler_with_subs();
        let handler = Arc::new(handler);
        let rid = Ulid::new();
        engine.create_resource(rid, None, None, 1, None).await.unwrap();

        let hid = Ulid::new();
        let expires = crate::clock::now_ms() + 60_000;
        let insert = format!(
            r#"INSERT INTO holds (id, resource_id, start, "end", expires_at) VALUES ('{hid}', '{rid}', 1000, 2000, {expires})"#
        );
        handler.run_statement(&engine, "test", &insert, &Format::UnifiedText).await.unwrap();

        let bid = Ulid::new();
        let mut tasks = Vec::new();
        {
            let handler = handler.clone();
            let engine = engine.clone();
            let commit = format!("UPDATE holds SET booking_id = '{bid}' WHERE id = '{hid}'");
            tasks.push(tokio::spawn(async move {
                handler.run_statement(&engine, "test", &commit, &Format::UnifiedText).await.is_ok()
            }));
        }
        for _ in 0..7 {
            let handler = handler.clone();
            let engine = engine.clone();
            let steal = format!(
                r#"INSERT INTO bookings (id, resource_id, start, "end") VALUES ('{}', '{rid}', 1000, 2000)"#,
                Ulid::new()
            );
            tasks.push(tokio::spawn(async move {
                handler.run_statement(&engine, "test", &steal, &Format::UnifiedText).await.is_ok()
            }));
        }

        let mut results = Vec::new();
        for task in tasks {
            results.push(task.await.unwrap());
        }
        assert!(results[0], "the holder's commit must win its own span");
        assert!(results[1..].iter().all(|ok| !ok), "no competing booking may squeeze in");

        assert!(engine.get_holds(rid, &[]).await.unwrap().is_empty());
        let bookings = engine.get_bookings(rid, &[]).await.unwrap();
        assert_eq!(bookings.len(), 1);
        assert_eq!(bookings[0].id, bid);
    }

    // ── answers and the disk (INV-12) ────────────────────────────

    /// A commit that memory shows and the disk does not have yet: the moment in which a second caller
    /// may ask about it.
    struct CommitUnderWay {
        handler: DeltaTHandler,
        engine: Arc<Engine>,
        wal: PathBuf,
        room: Ulid,
        other_room: Ulid,
        hold: Ulid,
        booking: Ulid,
        committing: JoinHandle<Result<(), crate::engine::EngineError>>,
    }

    impl CommitUnderWay {
        async fn start(flush_fails: bool) -> Self {
            use std::sync::atomic::Ordering::Relaxed;
            let handler = setup_handler_with_subs().0;
            let wal = test_wal_path(&format!("under_way_{}.wal", Ulid::new()));
            let engine = Arc::new(Engine::new(wal.clone(), Arc::new(NotifyHub::new())).unwrap());
            let [room, other_room, hold, booking] = std::array::from_fn(|_| Ulid::new());
            for id in [room, other_room] {
                engine.create_resource(id, None, None, 1, None).await.unwrap();
                engine.add_rule(Ulid::new(), id, Span::new(0, 10_000), false).await.unwrap();
            }
            engine.place_hold(hold, room, Span::new(1000, 2000), crate::clock::now_ms() + 60_000).await.unwrap();

            engine.wal_faults.delay_ms.store(300, Relaxed);
            engine.wal_faults.fail_next_flush.store(flush_fails, Relaxed);
            let committing = {
                let engine = engine.clone();
                tokio::spawn(async move { engine.commit_hold(hold, booking, None).await })
            };
            while engine.get_booking(booking).await.is_none() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            Self { handler, engine, wal, room, other_room, hold, booking, committing }
        }

        /// `HOLD`, `BOOKING`, `ROOM`, `OTHER` and `NEW` stand for ids. Returns the SQLSTATE, or "ok".
        async fn ask(&self, sql: &str) -> String {
            let ids = [
                ("HOLD", self.hold),
                ("BOOKING", self.booking),
                ("ROOM", self.room),
                ("OTHER", self.other_room),
                ("NEW", Ulid::new()),
            ];
            let sql = ids.iter().fold(sql.to_string(), |sql, (name, id)| sql.replace(name, &format!("'{id}'")));
            match self.handler.run_statement(&self.engine, "test", &sql, &Format::UnifiedText).await {
                Ok(_) => "ok".into(),
                Err(PgWireError::UserError(refusal)) => refusal.code.clone(),
                Err(other) => panic!("{sql}: {other}"),
            }
        }

        fn commit_is_on_disk(&self) -> bool {
            let log = crate::wal::Wal::replay(&self.wal).unwrap();
            log.iter().any(|event| matches!(event, Event::HoldsCommitted { .. }))
        }
    }

    /// What a second caller can ask and take the answer as proof that the commit went through.
    const ASKED_ABOUT_THE_COMMIT: [(&str, &str); 10] = [
        ("UPDATE holds SET booking_id = BOOKING WHERE id = HOLD", "42704"),
        ("INSERT INTO bookings (id, hold_id) VALUES (BOOKING, HOLD)", "42704"),
        ("DELETE FROM holds WHERE id = HOLD", "42704"),
        (r#"INSERT INTO bookings (id, resource_id, start, "end") VALUES (BOOKING, ROOM, 1000, 2000)"#, "23505"),
        (r#"INSERT INTO bookings (id, resource_id, start, "end") VALUES (BOOKING, ROOM, 1000, 2000), (NEW, OTHER, 1000, 2000)"#, "23505"),
        (r#"INSERT INTO holds (id, resource_id, start, "end", expires_at) VALUES (BOOKING, OTHER, 1000, 2000, 9000)"#, "23505"),
        (r#"INSERT INTO rules (id, resource_id, start, "end", blocking) VALUES (BOOKING, OTHER, 1000, 2000, true)"#, "23505"),
        ("SELECT * FROM bookings WHERE id = BOOKING", "ok"),
        ("SELECT * FROM holds WHERE id = HOLD", "ok"),
        // Built on the commit: it takes the time beside it.
        (r#"INSERT INTO bookings (id, resource_id, start, "end") VALUES (NEW, ROOM, 2000, 3000)"#, "ok"),
    ];

    #[tokio::test]
    async fn no_refusal_or_lookup_by_id_is_answered_before_the_disk_has_it() {
        let asked = ASKED_ABOUT_THE_COMMIT.map(|(sql, expected)| async move {
            let commit = CommitUnderWay::start(false).await;
            let answer = commit.ask(sql).await;
            assert!(commit.commit_is_on_disk(), "a crash could still take back what this answered: {sql}");
            assert_eq!(answer, expected, "{sql}");
            commit.committing.await.unwrap().unwrap();
        });
        futures::future::join_all(asked).await;
    }

    #[tokio::test]
    async fn an_answer_that_rests_on_a_failed_write_fails_too() {
        let asked = ASKED_ABOUT_THE_COMMIT.map(|(sql, _)| async move {
            let commit = CommitUnderWay::start(true).await;
            assert_eq!(commit.ask(sql).await, "58030", "{sql}");
            assert!(!commit.commit_is_on_disk());
            assert!(commit.committing.await.unwrap().is_err());
        });
        futures::future::join_all(asked).await;
    }

    /// A full disk, the likeliest way for a flush to fail: whoever asks while the write is under way or
    /// after the stop gets an error, and the log the tenant is rebuilt from has the hold, not the booking.
    #[tokio::test]
    async fn on_a_full_disk_nobody_is_told_of_the_booking_and_the_hold_is_still_there() {
        const BOOKED: &str = "SELECT * FROM bookings WHERE id = BOOKING";
        let mut commit = CommitUnderWay::start(true).await;
        assert_eq!(commit.ask(BOOKED).await, "58030", "asked while the write was under way");
        assert!(commit.engine.is_failed(), "the tenant goes on after a failed flush");
        assert_eq!(commit.ask(BOOKED).await, "58030", "asked after the stop");

        commit.engine = Arc::new(Engine::new(commit.wal.clone(), Arc::new(NotifyHub::new())).unwrap());
        assert!(commit.engine.get_booking(commit.booking).await.is_none());
        assert_eq!(commit.ask("UPDATE holds SET booking_id = BOOKING WHERE id = HOLD").await, "ok");
        assert!(commit.commit_is_on_disk());
    }

    /// How a client settles a commit whose answer it never got (tap's `commit-outcome.ts`): give the hold
    /// back, then read the list. The list does not wait, but the refusal before it did.
    #[tokio::test]
    async fn a_list_read_after_the_hold_was_refused_as_gone_survives_a_crash() {
        let commit = CommitUnderWay::start(false).await;
        assert_eq!(commit.ask("DELETE FROM holds WHERE id = HOLD").await, "42704");
        let listed = commit.engine.get_bookings(commit.room, &[]).await.unwrap();
        assert!(listed.iter().any(|b| b.id == commit.booking));

        let left_by_the_crash = commit.wal.with_extension("crash");
        std::fs::copy(&commit.wal, &left_by_the_crash).unwrap();
        let restarted = Engine::new(left_by_the_crash, Arc::new(NotifyHub::new())).unwrap();
        assert!(restarted.get_booking(commit.booking).await.is_some());
    }

    #[tokio::test]
    async fn lists_and_free_time_do_not_wait_for_the_disk() {
        let asked = [
            ("SELECT * FROM bookings WHERE resource_id = ROOM", "ok"),
            ("SELECT * FROM bookings WHERE resource_id IN (ROOM, OTHER)", "ok"),
            ("SELECT * FROM holds WHERE resource_id = ROOM", "ok"),
            ("SELECT * FROM holds WHERE resource_id IN (ROOM, OTHER)", "ok"),
            (r#"SELECT * FROM availability WHERE resource_id = ROOM AND start >= 0 AND "end" <= 9000"#, "ok"),
            (r#"INSERT INTO bookings (id, resource_id, start, "end") VALUES (NEW, ROOM, 1500, 2500)"#, "40001"),
            ("SELECT * FROM rules WHERE resource_id = ROOM", "ok"),
            ("SELECT * FROM resources", "ok"),
        ]
        .map(|(sql, expected)| async move {
            let commit = CommitUnderWay::start(false).await;
            assert_eq!(commit.ask(sql).await, expected, "{sql}");
            assert!(!commit.committing.is_finished(), "waited for the disk: {sql}");
            commit.committing.await.unwrap().unwrap();
        });
        futures::future::join_all(asked).await;
    }

    // ── metrics recording ────────────────────────────────────────

    use crate::test_metrics::{block_on, with_metrics};

    #[tokio::test]
    async fn resolve_engine_returns_the_sanitized_tenant_label() {
        // Raw aliases like "acme!" pass auth and reach tenant "acme"'s engine (sanitize
        // collapses them), so the metric label must be the sanitized engine key: labeling
        // with the raw name mints a fresh series per alias, unbounded by MAX_TENANTS.
        let dir = std::env::temp_dir().join("deltat_test_wire_tenant_label");
        std::fs::create_dir_all(&dir).unwrap();
        let tm = Arc::new(TenantManager::new(dir, 1000, 604_800_000));
        let (tx, _rx) = mpsc::unbounded_channel();
        let handler = DeltaTHandler::with_subscriptions(tm, tx);
        let mut client =
            pgwire::api::DefaultClient::<String>::new("127.0.0.1:0".parse().unwrap(), false);
        client
            .metadata_mut()
            .insert("database".to_string(), "acme!".to_string());
        let (_engine, tenant) = handler.resolve_engine(&client).unwrap();
        assert_eq!(tenant, "acme");
    }

    /// The exporter is off by default, and these are the only labelled calls on the query path,
    /// so a disabled server must not pay for the labels it will never export.
    #[test]
    fn query_metrics_are_skipped_when_no_recorder_is_installed() {
        let elapsed = std::time::Duration::from_millis(1);

        let labels = [
            ("command", "select_availability"),
            ("status", "ok"),
            ("kind", "none"),
            ("tenant", "acme"),
        ];

        let (off, ()) = with_metrics(|| {
            record_query_metrics("select_availability", "ok", "none", "acme", elapsed, false);
        });
        assert_eq!(
            off.counter_total(crate::observability::QUERIES_TOTAL, &labels),
            0,
            "the counter must not record while disabled"
        );
        assert!(
            off.histogram_values(crate::observability::QUERY_DURATION_SECONDS)
                .is_empty(),
            "the histogram must not record while disabled"
        );

        let (on, ()) = with_metrics(|| {
            record_query_metrics("select_availability", "ok", "none", "acme", elapsed, true);
        });
        assert_eq!(
            on.counter_total(crate::observability::QUERIES_TOTAL, &labels),
            1,
            "the counter records when enabled"
        );
        assert_eq!(
            on.histogram_values(crate::observability::QUERY_DURATION_SECONDS)
                .len(),
            1,
            "the histogram records when enabled"
        );
    }

    #[test]
    fn run_statement_labels_tenant_status_and_error_kind() {
        // One counter answers "which tenant went hot, and were those conflicts or failures":
        // command, status, tenant, and the engine error kind ("none" on success) on every query.
        let (log, ()) = with_metrics(|| {
            block_on(async {
                let (handler, _rx, engine) = setup_handler_with_subs();
                let rid = Ulid::new();
                engine.create_resource(rid, None, None, 1, None).await.unwrap();
                let ok_sql = format!("SELECT * FROM bookings WHERE resource_id = '{rid}'");
                handler.run_statement(&engine, "acme", &ok_sql, &Format::UnifiedText).await.unwrap();

                let missing = Ulid::new();
                let bad_sql = format!(
                    r#"INSERT INTO bookings (id, resource_id, start, "end") VALUES ('{}', '{missing}', 1000, 2000)"#,
                    Ulid::new()
                );
                assert!(handler.run_statement(&engine, "acme", &bad_sql, &Format::UnifiedText).await.is_err());
            })
        });

        let queries = crate::observability::QUERIES_TOTAL;
        assert_eq!(
            log.counter_total(
                queries,
                &[("command", "select_bookings"), ("status", "ok"), ("kind", "none"), ("tenant", "acme")],
            ),
            1
        );
        assert_eq!(
            log.counter_total(
                queries,
                &[("command", "insert_booking"), ("status", "error"), ("kind", "not_found"), ("tenant", "acme")],
            ),
            1
        );
        assert!(log.histogram_recorded(
            crate::observability::QUERY_DURATION_SECONDS,
            &[("command", "select_bookings"), ("tenant", "acme")],
        ));
        assert_eq!(
            log.counter_total(crate::observability::ENGINE_ERRORS_TOTAL, &[("kind", "not_found")]),
            1
        );
    }

    #[test]
    fn run_statement_counts_rejected_statements() {
        // Unparseable and oversized statements die before execution; they must show up in
        // PARSE_ERRORS_TOTAL instead of vanishing from every metric.
        let (log, ()) = with_metrics(|| {
            block_on(async {
                let (handler, _rx, engine) = setup_handler_with_subs();
                assert!(handler.run_statement(&engine, "t", "THIS IS NOT SQL", &Format::UnifiedText).await.is_err());
                let oversized = format!("SELECT 1 -- {}", "x".repeat(MAX_QUERY_LEN));
                assert!(handler.run_statement(&engine, "t", &oversized, &Format::UnifiedText).await.is_err());
            })
        });
        assert_eq!(log.counter_total(crate::observability::PARSE_ERRORS_TOTAL, &[]), 2);
        // Neither rejection became a Command, so the query counter must not move.
        assert_eq!(log.counter_total(crate::observability::QUERIES_TOTAL, &[]), 0);
    }

    #[test]
    fn slow_queries_counted_only_at_or_over_an_enabled_threshold() {
        // Matches log_min_duration_statement semantics: fires at or over the threshold, and a
        // zero threshold disables it entirely.
        let (log, ()) = with_metrics(|| {
            record_slow_query("select_bookings", "acme", Duration::from_millis(150), 100);
            record_slow_query("select_bookings", "acme", Duration::from_millis(50), 100);
            record_slow_query("select_bookings", "acme", Duration::from_millis(150), 0);
        });
        assert_eq!(
            log.counter_total(
                crate::observability::SLOW_QUERIES_TOTAL,
                &[("command", "select_bookings")],
            ),
            1
        );
    }

    #[test]
    fn engine_err_speaks_the_error_taxonomy() {
        // A lost race must reach the client as SQLSTATE 40001 (serialization_failure), the code
        // drivers already retry on, not a catch-all P0001 that forces string-matching. The same
        // conversion is where the taxonomy counter fires, one increment per engine error.
        let (log, err) = with_metrics(|| {
            engine_err(crate::engine::EngineError::Conflict(Ulid::nil()), None, None)
        });
        let PgWireError::UserError(info) = err else {
            panic!("expected UserError");
        };
        assert_eq!(info.code, "40001");
        assert_eq!(
            log.counter_total(crate::observability::ENGINE_ERRORS_TOTAL, &[("kind", "conflict")]),
            1
        );
    }

    /// A refusal with nothing to offer must look exactly as it did before counter-offers existed.
    /// Absence of DETAIL has to stay a legal wire state, because that is what lets the kill switch
    /// and an older kernel be indistinguishable from "nothing was free".
    #[test]
    fn a_refusal_without_an_offer_carries_no_detail_or_hint() {
        let err = engine_err(crate::engine::EngineError::Conflict(Ulid::nil()), None, None);
        let PgWireError::UserError(info) = err else {
            panic!("expected UserError");
        };
        assert_eq!(info.detail, None);
        assert_eq!(info.hint, None);
    }

    /// The conflict message must not name the allocation that won.
    ///
    /// It used to. That handed a losing caller the id of an allocation it has no other way to see,
    /// and `cancel_booking` takes an id and nothing else, so cheap failing INSERTs enumerated what
    /// could then be cancelled. Audit 2026-08-26, ship-blocker 2.
    #[test]
    fn a_conflict_never_names_the_winning_allocation() {
        let winner = Ulid::new();
        let err = engine_err(crate::engine::EngineError::Conflict(winner), None, None);
        let PgWireError::UserError(info) = err else {
            panic!("expected UserError");
        };
        assert!(
            !info.message.contains(&winner.to_string()),
            "the winner's id leaked into the wire message: {}",
            info.message
        );
    }

    /// The DETAIL body must parse as JSON and must say, in the payload itself, that nothing was
    /// set aside. A model that reads only `alternatives` must not be able to conclude otherwise.
    #[test]
    fn an_offer_reaches_the_wire_as_json_that_says_reserved_false() {
        let offer = crate::engine::CounterOffer {
            requested: Span::new(1_000, 2_000),
            as_of: 500,
            alternatives: vec![Span::new(3_000, 4_000), Span::new(5_000, 6_000)],
            unscheduled: false,
            open: true,
            blocked_by: None,
        };
        let rid = Ulid::new();
        let err = engine_err(
            crate::engine::EngineError::Conflict(Ulid::new()),
            Some(Box::new(offer)),
            Some(rid),
        );
        let PgWireError::UserError(info) = err else {
            panic!("expected UserError");
        };
        let detail = info.detail.expect("an offer must produce DETAIL");
        let v: serde_json::Value = serde_json::from_str(&detail).expect("DETAIL must be JSON");

        assert_eq!(v["deltat"], 1);
        assert_eq!(v["reserved"], false);
        assert_eq!(v["retry_same_span"], true, "a conflict is a lost race");
        assert_eq!(v["schedule"], "known");
        assert_eq!(v["alternatives"].as_array().unwrap().len(), 2);
        assert_eq!(v["alternatives"][0]["start"], 3_000);
        assert_eq!(v["resource_id"], rid.to_string());
        let hint = info.hint.expect("an offer must produce a HINT");
        assert!(hint.contains("None is reserved"), "hint was: {hint}");
        assert!(hint.contains("place a hold"), "hint was: {hint}");
    }

    /// A schedule refusal carries alternatives but must NOT claim the same span is worth retrying.
    /// Alternatives and retryability are different questions, and conflating them would have a
    /// client hammer a span that will never open.
    #[test]
    fn a_schedule_refusal_offers_alternatives_but_denies_retrying_the_same_span() {
        let offer = crate::engine::CounterOffer {
            requested: Span::new(1_000, 2_000),
            as_of: 500,
            alternatives: vec![Span::new(9_000, 10_000)],
            unscheduled: false,
            open: false,
            blocked_by: None,
        };
        let err = engine_err(
            crate::engine::EngineError::ClosedBySchedule {
                span: Span::new(1_000, 2_000),
                closed: vec![Span::new(1_000, 2_000)],
            },
            Some(Box::new(offer)),
            None,
        );
        let PgWireError::UserError(info) = err else {
            panic!("expected UserError");
        };
        assert_eq!(info.code, "23514");
        let v: serde_json::Value =
            serde_json::from_str(&info.detail.expect("DETAIL")).expect("JSON");
        assert_eq!(v["retry_same_span"], false);
        assert_eq!(v["alternatives"].as_array().unwrap().len(), 1);
        // resource_id is omitted rather than null when the statement did not address a resource.
        assert!(v.get("resource_id").is_none());
    }

    /// An unscheduled resource must report that distinctly. An empty list would read as "full",
    /// and this resource accepts anything that does not collide.
    #[test]
    fn an_unscheduled_resource_says_so_rather_than_offering_an_empty_list() {
        let offer = crate::engine::CounterOffer {
            requested: Span::new(1_000, 2_000),
            as_of: 500,
            alternatives: vec![],
            unscheduled: true,
            open: true,
            blocked_by: None,
        };
        let err = engine_err(
            crate::engine::EngineError::Conflict(Ulid::nil()),
            Some(Box::new(offer)),
            None,
        );
        let PgWireError::UserError(info) = err else {
            panic!("expected UserError");
        };
        let v: serde_json::Value =
            serde_json::from_str(&info.detail.expect("DETAIL")).expect("JSON");
        assert_eq!(v["schedule"], "unscheduled");
        assert!(info.hint.unwrap().contains("no opening hours"));
    }

    #[test]
    fn forwarder_counts_lagged_notifications() {
        // Lagged(n) carries how many events the ring dropped for this subscriber. Those drops are
        // a client silently going stale, so they must land in NOTIFICATIONS_LAGGED_TOTAL.
        let (log, ()) = with_metrics(|| {
            block_on(async {
                use tokio::sync::broadcast;
                let (btx, brx) = broadcast::channel::<Notice>(1);
                let (mtx, mut mrx) = mpsc::channel(16);
                let mk = || {
                    Notice::of(&Event::BookingConfirmed {
                        id: Ulid::new(),
                        resource_id: Ulid::new(),
                        span: Span::new(1000, 2000),
                        label: None,
                    })
                };
                btx.send(mk()).unwrap();
                btx.send(mk()).unwrap();
                btx.send(mk()).unwrap(); // 2 behind a cap-1 ring, as in forwarder_survives_broadcast_lag
                tokio::spawn(forward_resource_events(brx, mtx, "resource_x".into()));
                tokio::time::timeout(Duration::from_secs(1), mrx.recv())
                    .await
                    .expect("forwarder must not hang");
            })
        });
        assert_eq!(
            log.counter_total(crate::observability::NOTIFICATIONS_LAGGED_TOTAL, &[]),
            2
        );
    }
}
