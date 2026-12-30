//! End-to-end coverage of the extended query protocol (Parse/Bind/Describe/Execute) through a
//! real client. This is the surface the advertised SDK clients (Bun SQL, postgres.js) actually
//! use; the simple protocol is covered by tests/listen_notify.rs, and before these tests the
//! extended path was exercised only by in-process unit tests that hand-build a Portal.

mod common;

use common::{connect, data_rows, start_test_server};
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Client, Row};
use ulid::Ulid;

const INSERT_BOOKING: &str =
    r#"INSERT INTO bookings (id, resource_id, start, "end", label) VALUES ($1, $2, $3, $4, $5)"#;

/// A resource with an open rule over 1000..2000 so bookings inside that span are admitted.
async fn create_bookable_resource(client: &Client) -> Ulid {
    let rid = Ulid::new();
    client
        .batch_execute(&format!("INSERT INTO resources (id) VALUES ('{rid}')"))
        .await
        .unwrap();
    let rule = Ulid::new();
    client
        .batch_execute(&format!(
            r#"INSERT INTO rules (id, resource_id, start, "end", blocking) VALUES ('{rule}', '{rid}', 1000, 2000, false)"#
        ))
        .await
        .unwrap();
    rid
}

#[tokio::test]
async fn prepared_insert_binds_params_and_roundtrips() {
    let (addr, _tm) = start_test_server().await;
    let client = connect(addr, "test").await;
    let rid = create_bookable_resource(&client).await;

    let stmt = client.prepare(INSERT_BOOKING).await.unwrap();
    // Describe over the wire: five placeholders, all declared VARCHAR (text substitution).
    assert_eq!(stmt.params(), &[Type::VARCHAR; 5]);

    let bid = Ulid::new().to_string();
    let rid_s = rid.to_string();
    // The quote exercises escaping through real Bind bytes, not a hand-built portal.
    let label = "O'Brien's slot";
    let params: [&(dyn ToSql + Sync); 5] = [&bid, &rid_s, &"1200", &"1400", &label];
    let inserted = client.execute(&stmt, &params).await.unwrap();
    assert_eq!(inserted, 1);

    // Verify through the independently covered simple protocol.
    let rows = data_rows(
        &client,
        &format!("SELECT * FROM bookings WHERE resource_id = '{rid_s}'"),
    )
    .await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get(0), Some(bid.as_str()));
    assert_eq!(rows[0].get(2), Some("1200"));
    assert_eq!(rows[0].get(3), Some("1400"));
    assert_eq!(rows[0].get(4), Some(label));
}

#[tokio::test]
async fn prepared_insert_with_null_parameter() {
    let (addr, _tm) = start_test_server().await;
    let client = connect(addr, "test").await;
    let rid = create_bookable_resource(&client).await;

    let stmt = client.prepare(INSERT_BOOKING).await.unwrap();
    let bid = Ulid::new().to_string();
    let rid_s = rid.to_string();
    let no_label: Option<&str> = None;
    let params: [&(dyn ToSql + Sync); 5] = [&bid, &rid_s, &"1200", &"1400", &no_label];
    let inserted = client.execute(&stmt, &params).await.unwrap();
    assert_eq!(inserted, 1);

    let rows = data_rows(
        &client,
        &format!("SELECT * FROM bookings WHERE resource_id = '{rid_s}'"),
    )
    .await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get(0), Some(bid.as_str()));
    assert_eq!(rows[0].get(4), None, "NULL bound parameter must stay a NULL label");
}

#[tokio::test]
async fn describe_select_reports_params_and_schema() {
    let (addr, _tm) = start_test_server().await;
    let client = connect(addr, "test").await;
    let rid = create_bookable_resource(&client).await;
    let rid_s = rid.to_string();

    let bid = Ulid::new();
    client
        .batch_execute(&format!(
            r#"INSERT INTO bookings (id, resource_id, start, "end", label) VALUES ('{bid}', '{rid_s}', 1200, 1400, 'window seat')"#
        ))
        .await
        .unwrap();

    let stmt = client
        .prepare("SELECT * FROM bookings WHERE resource_id = $1")
        .await
        .unwrap();
    assert_eq!(stmt.params(), &[Type::VARCHAR]);
    let columns: Vec<(&str, Type)> = stmt
        .columns()
        .iter()
        .map(|c| (c.name(), c.type_().clone()))
        .collect();
    assert_eq!(
        columns,
        vec![
            ("id", Type::VARCHAR),
            ("resource_id", Type::VARCHAR),
            ("start", Type::INT8),
            ("end", Type::INT8),
            ("label", Type::VARCHAR),
        ]
    );

    let rows = client.query(&stmt, &[&rid_s]).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, String>("id"), bid.to_string());
    assert_eq!(rows[0].get::<_, String>("label"), "window seat");
}

#[tokio::test]
async fn prepared_availability_query_matches_simple_protocol() {
    let (addr, _tm) = start_test_server().await;
    let client = connect(addr, "test").await;
    let rid = create_bookable_resource(&client).await;
    let rid_s = rid.to_string();

    let bid = Ulid::new();
    client
        .batch_execute(&format!(
            r#"INSERT INTO bookings (id, resource_id, start, "end") VALUES ('{bid}', '{rid_s}', 1200, 1400)"#
        ))
        .await
        .unwrap();

    let stmt = client
        .prepare(r#"SELECT * FROM availability WHERE resource_id = $1 AND start >= $2 AND "end" <= $3"#)
        .await
        .unwrap();
    assert_eq!(stmt.params(), &[Type::VARCHAR; 3]);
    let params: [&(dyn ToSql + Sync); 3] = [&rid_s, &"1000", &"2000"];
    let extended = client.query(&stmt, &params).await.unwrap();

    let simple = data_rows(
        &client,
        &format!(
            r#"SELECT * FROM availability WHERE resource_id = '{rid_s}' AND start >= 1000 AND "end" <= 2000"#
        ),
    )
    .await;

    // The booking splits the 1000..2000 rule into two free windows.
    assert_eq!(simple.len(), 2);
    assert_eq!(simple[0].get(1), Some("1000"));
    assert_eq!(simple[0].get(2), Some("1200"));
    assert_eq!(simple[1].get(1), Some("1400"));
    assert_eq!(simple[1].get(2), Some("2000"));

    assert_eq!(extended.len(), simple.len());
    for (row, text) in extended.iter().zip(&simple) {
        assert_eq!(row.get::<_, String>("resource_id"), rid_s);
        assert_eq!(Some(row.get::<_, i64>("start").to_string().as_str()), text.get("start"));
        assert_eq!(Some(row.get::<_, i64>("end").to_string().as_str()), text.get("end"));
    }
}

/// tokio-postgres asks for every result column in binary, so a typed read only works when the
/// server encodes what Bind requested. One read per result shape, NULLs and the boolean included.
#[tokio::test]
async fn prepared_reads_decode_typed_columns_in_binary() {
    let (addr, _tm) = start_test_server().await;
    let client = connect(addr, "test").await;
    let parent = create_bookable_resource(&client).await.to_string();
    let rid = Ulid::new().to_string();
    let [open, closed, labelled, unlabelled, hold] = std::array::from_fn(|_| Ulid::new().to_string());
    for sql in [
        format!("INSERT INTO resources (id, parent_id, name, capacity, buffer_after) VALUES ('{rid}', '{parent}', 'Court 1', 1, 50)"),
        format!(r#"INSERT INTO rules (id, resource_id, start, "end", blocking) VALUES ('{open}', '{rid}', 1000, 2000, false)"#),
        format!(r#"INSERT INTO rules (id, resource_id, start, "end", blocking) VALUES ('{closed}', '{rid}', 1900, 2000, true)"#),
        format!(r#"INSERT INTO bookings (id, resource_id, start, "end", label) VALUES ('{labelled}', '{rid}', 1000, 1100, 'Alex')"#),
        format!(r#"INSERT INTO bookings (id, resource_id, start, "end") VALUES ('{unlabelled}', '{rid}', 1200, 1300)"#),
        // The server clamps a far-future expiry to its own ceiling, so this hold stays live.
        format!(r#"INSERT INTO holds (id, resource_id, start, "end", expires_at) VALUES ('{hold}', '{rid}', 1400, 1500, 32503680000000)"#),
    ] {
        client.batch_execute(&sql).await.unwrap();
    }
    let span = |row: &Row| (row.get::<_, i64>("start"), row.get::<_, i64>("end"));

    // 50 of buffer after each allocation, and the blocking rule closes the day at 1900.
    let free = vec![(1150, 1200), (1350, 1400), (1550, 1900)];
    for sql in [
        r#"SELECT * FROM availability WHERE resource_id = $1 AND start >= 1000 AND "end" <= 2000"#,
        r#"SELECT * FROM availability WHERE resource_id IN ($1) AND start >= 1000 AND "end" <= 2000"#,
        r#"SELECT * FROM availability WHERE resource_id IN ($1) AND min_available = 1 AND start >= 1000 AND "end" <= 2000"#,
    ] {
        let rows = client.query(sql, &[&rid]).await.unwrap();
        assert_eq!(rows.iter().map(span).collect::<Vec<_>>(), free, "{sql}");
    }

    for sql in [
        "SELECT * FROM bookings WHERE resource_id = $1",
        "SELECT * FROM bookings WHERE resource_id IN ($1)",
    ] {
        let rows = client.query(sql, &[&rid]).await.unwrap();
        let bookings: Vec<_> =
            rows.iter().map(|r| (r.get("id"), span(r), r.get::<_, Option<&str>>("label"))).collect();
        assert_eq!(
            bookings,
            vec![(labelled.as_str(), (1000, 1100), Some("Alex")), (unlabelled.as_str(), (1200, 1300), None)],
            "{sql}"
        );
    }
    let one = client.query_one("SELECT * FROM bookings WHERE id = $1", &[&unlabelled]).await.unwrap();
    assert_eq!((one.get("id"), span(&one)), (unlabelled.as_str(), (1200, 1300)));

    let text = data_rows(&client, &format!("SELECT * FROM holds WHERE resource_id = '{rid}'")).await;
    for (sql, id) in [
        ("SELECT * FROM holds WHERE resource_id = $1", &rid),
        ("SELECT * FROM holds WHERE resource_id IN ($1)", &rid),
        ("SELECT * FROM holds WHERE id = $1", &hold),
    ] {
        let rows = client.query(sql, &[id]).await.unwrap();
        assert_eq!(rows.len(), 1, "{sql}");
        assert_eq!((rows[0].get("id"), span(&rows[0])), (hold.as_str(), (1400, 1500)), "{sql}");
        // Clamped by the server, so the only known value is the one the simple protocol reports.
        let expires_at = rows[0].get::<_, i64>("expires_at").to_string();
        assert_eq!(text[0].get("expires_at"), Some(expires_at.as_str()), "{sql}");
    }

    let rows = client.query("SELECT * FROM rules WHERE resource_id = $1", &[&rid]).await.unwrap();
    let mut rules: Vec<_> = rows.iter().map(|r| (span(r), r.get::<_, bool>("blocking"))).collect();
    rules.sort_unstable();
    assert_eq!(rules, vec![((1000, 2000), false), ((1900, 2000), true)]);

    let resource = |id: String| {
        let client = &client;
        async move { client.query_one("SELECT * FROM resources WHERE id = $1", &[&id]).await.unwrap() }
    };
    let child = resource(rid).await;
    assert_eq!(child.get::<_, Option<&str>>("parent_id"), Some(parent.as_str()));
    assert_eq!(child.get::<_, Option<&str>>("name"), Some("Court 1"));
    assert_eq!(child.get::<_, i64>("capacity"), 1);
    assert_eq!(child.get::<_, Option<i64>>("buffer_after"), Some(50));
    let root = resource(parent).await;
    assert_eq!(root.get::<_, Option<&str>>("parent_id"), None);
    assert_eq!(root.get::<_, Option<&str>>("name"), None);
    assert_eq!(root.get::<_, Option<i64>>("buffer_after"), None);
}

// ── The "any Postgres client" promise ──────────────────────────────────────
//
// README.md tells people to connect any Postgres client. The parser used to drop ANDed range
// predicates on bookings/holds reads, so the most obvious query a client can write returned every
// row with a success code. Nothing caught it because the unit tests only covered the shapes our own
// SDK emits, and the SDK windows client-side precisely because the kernel ignored the predicate.
// These drive a real client over the wire, which is where the promise actually lives.

#[tokio::test]
async fn a_range_predicate_over_the_wire_actually_filters() {
    let (addr, _tm) = start_test_server().await;
    let client = connect(addr, "default").await;
    let rid = create_bookable_resource(&client).await;

    // Every placeholder is declared VARCHAR on this wire (values are substituted as text), so the
    // numeric bounds bind as strings exactly like the tests above.
    for (start, end) in [("1000", "1200"), ("1200", "1400"), ("1400", "1600")] {
        let bid = Ulid::new().to_string();
        let rid_s = rid.to_string();
        let params: [&(dyn ToSql + Sync); 5] = [&bid, &rid_s, &start, &end, &"held"];
        client.execute(INSERT_BOOKING, &params).await.unwrap();
    }

    let all = data_rows(&client, &format!("SELECT * FROM bookings WHERE resource_id = '{rid}'")).await;
    assert_eq!(all.len(), 3, "sanity: three bookings exist");

    // Containment: only the middle booking sits entirely inside [1200, 1400].
    let contained = data_rows(
        &client,
        &format!(r#"SELECT * FROM bookings WHERE resource_id = '{rid}' AND start >= 1200 AND "end" <= 1400"#),
    )
    .await;
    assert_eq!(contained.len(), 1, "a range predicate must filter, not be ignored");

    // A bound that excludes everything must return nothing, not everything.
    let none = data_rows(
        &client,
        &format!("SELECT * FROM bookings WHERE resource_id = '{rid}' AND start >= 9999"),
    )
    .await;
    assert!(none.is_empty(), "an unsatisfiable bound must return no rows");
}

#[tokio::test]
async fn an_unsupported_predicate_fails_loudly_over_the_wire() {
    let (addr, _tm) = start_test_server().await;
    let client = connect(addr, "default").await;
    let rid = create_bookable_resource(&client).await;

    // Wrong data with a success code is worse than a failed query, so this must be an error.
    let result = client
        .simple_query(&format!(
            "SELECT * FROM bookings WHERE resource_id = '{rid}' AND label = 'Alex'"
        ))
        .await;
    assert!(result.is_err(), "an unhonourable predicate must not return rows");
}

/// Over a real socket, the clauses deltat cannot honour must come back as errors rather than as a
/// confident answer to a different question.
///
/// Driven through tokio-postgres rather than the SDK, because the SDK only ever sends
/// `SELECT * FROM <table> WHERE ...`. Testing only the shapes the SDK emits is exactly what let the
/// original silent-drop bug survive 480 tests, so the point here is to speak SQL the SDK never would.
#[tokio::test]
async fn clauses_the_engine_cannot_honour_fail_over_the_wire() {
    let (addr, _tm) = start_test_server().await;
    let client = connect(addr, "default").await;
    let rid = create_bookable_resource(&client).await;

    for sql in [
        // A recognised column with an operator the parser skipped: this used to return slots
        // shorter than the caller asked for.
        format!("SELECT * FROM availability WHERE resource_id = '{rid}' AND start >= 1000 AND \"end\" <= 2000 AND min_duration > 500"),
        // A column availability does not have.
        format!("SELECT * FROM availability WHERE resource_id = '{rid}' AND start >= 1000 AND \"end\" <= 2000 AND label = 'x'"),
        // Parsed and discarded: LIMIT 200 used to return every row.
        format!("SELECT * FROM bookings WHERE resource_id = '{rid}' LIMIT 200"),
        format!("SELECT * FROM bookings WHERE resource_id = '{rid}' ORDER BY start DESC"),
        // A column list: the caller asked for one column and received all of them.
        format!("SELECT start FROM bookings WHERE resource_id = '{rid}'"),
        // A silent write failure: this replied UPDATE 1, changed nothing, and still wrote a
        // no-op record to the WAL.
        format!("UPDATE resources SET capcity = 5 WHERE id = '{rid}'"),
    ] {
        assert!(
            client.simple_query(&sql).await.is_err(),
            "must be refused over the wire rather than silently ignored: {sql}"
        );
    }

    // The supported shapes still work, so this is a sharpened contract and not a blanket ban.
    client
        .simple_query(&format!("SELECT * FROM bookings WHERE resource_id = '{rid}'"))
        .await
        .expect("a plain read must still work");
    client
        .simple_query(&format!(
            "SELECT * FROM availability WHERE resource_id = '{rid}' AND start >= 1000 AND \"end\" <= 2000"
        ))
        .await
        .expect("a supported availability read must still work");
}

/// A refused booking must reach an ordinary Postgres client with its alternatives in the standard
/// DETAIL field, and must not name the allocation that won.
///
/// Driven through tokio-postgres rather than the SDK on purpose: DETAIL is a protocol field, and
/// the claim being tested is that a plain Postgres client can read the counter-offer without
/// knowing anything about deltat.
#[tokio::test]
async fn a_refusal_carries_its_alternatives_in_the_detail_field() {
    let (addr, _tm) = start_test_server().await;
    let client = connect(addr, "default").await;

    let rid = Ulid::new();
    client
        .batch_execute(&format!("INSERT INTO resources (id) VALUES ('{rid}')"))
        .await
        .unwrap();
    // Open 0..10000, with 1000..2000 taken. A second request for 1000..2000 must be refused and
    // offered something out of the remaining open time.
    client
        .batch_execute(&format!(
            r#"INSERT INTO rules (id, resource_id, start, "end", blocking) VALUES ('{}', '{rid}', 0, 10000, false)"#,
            Ulid::new()
        ))
        .await
        .unwrap();
    let winner = Ulid::new();
    client
        .batch_execute(&format!(
            r#"INSERT INTO bookings (id, resource_id, start, "end") VALUES ('{winner}', '{rid}', 1000, 2000)"#
        ))
        .await
        .unwrap();

    let err = client
        .batch_execute(&format!(
            r#"INSERT INTO bookings (id, resource_id, start, "end") VALUES ('{}', '{rid}', 1000, 2000)"#,
            Ulid::new()
        ))
        .await
        .expect_err("the span is already allocated");

    let db = err.as_db_error().expect("a database error with fields");
    assert_eq!(db.code().code(), "40001", "a lost race is serialization_failure");

    // The winner's id must not cross the wire. It used to, which let a caller enumerate
    // allocations on a resource it cannot read and then cancel them.
    assert!(
        !db.message().contains(&winner.to_string()),
        "the winning allocation's id leaked: {}",
        db.message()
    );

    let detail = db.detail().expect("a refusal with alternatives must carry DETAIL");
    let v: serde_json::Value = serde_json::from_str(detail).expect("DETAIL must be JSON");
    assert_eq!(v["reserved"], false, "nothing is ever set aside by an offer");
    assert_eq!(v["deltat"], 1);
    let alts = v["alternatives"].as_array().expect("alternatives array");
    assert!(!alts.is_empty(), "there was free time either side of the taken span");

    // The contract that matters: what was offered is actually bookable.
    for alt in alts {
        let (start, end) = (alt["start"].as_i64().unwrap(), alt["end"].as_i64().unwrap());
        client
            .batch_execute(&format!(
                r#"INSERT INTO bookings (id, resource_id, start, "end") VALUES ('{}', '{rid}', {start}, {end})"#,
                Ulid::new()
            ))
            .await
            .unwrap_or_else(|e| panic!("offered span [{start}, {end}) was refused: {e}"));
    }
}

/// A hold runs out, a booking does not, so a refused caller needs to know which one it met: wait for
/// the first, look elsewhere after the second.
#[tokio::test]
async fn a_refusal_says_whether_a_hold_or_a_booking_is_in_the_way() {
    let (addr, _tm) = start_test_server().await;
    let client = connect(addr, "default").await;
    let detail_of_refusal = async |rid: Ulid, start: i64, end: i64| -> serde_json::Value {
        let refused = client
            .batch_execute(&format!(
                r#"INSERT INTO bookings (id, resource_id, start, "end") VALUES ('{}', '{rid}', {start}, {end})"#,
                Ulid::new()
            ))
            .await
            .expect_err("the span must be refused");
        let detail = refused.as_db_error().and_then(|e| e.detail()).expect("a refusal with DETAIL").to_string();
        serde_json::from_str(&detail).unwrap()
    };
    let write = async |sql: String| client.batch_execute(&sql).await.unwrap();
    let hold = |rid: Ulid, start: i64, end: i64| {
        let id = Ulid::new();
        (id, format!(
            r#"INSERT INTO holds (id, resource_id, start, "end", expires_at) VALUES ('{id}', '{rid}', {start}, {end}, 32503680000000)"#
        ))
    };
    let book = |rid: Ulid, start: i64, end: i64| format!(
        r#"INSERT INTO bookings (id, resource_id, start, "end") VALUES ('{}', '{rid}', {start}, {end})"#,
        Ulid::new()
    );

    // Open 1000..2000. The hold takes all of it, so there is nothing else to offer: exactly when
    // knowing that it may come back matters most.
    let held = create_bookable_resource(&client).await;
    let (hold_id, place) = hold(held, 1000, 2000);
    write(place).await;
    let detail = detail_of_refusal(held, 1200, 1400).await;
    assert_eq!(detail["blocked_by"], "hold");
    assert_eq!(detail["alternatives"], serde_json::json!([]));
    assert!(!detail.to_string().contains(&hold_id.to_string()), "whose hold it is stays private");

    // Both overlap: the booking stays when the hold runs out.
    let both = create_bookable_resource(&client).await;
    write(hold(both, 1000, 1300).1).await;
    write(book(both, 1300, 1500)).await;
    assert_eq!(detail_of_refusal(both, 1200, 1400).await["blocked_by"], "booking");

    // Two places, one booked and one held: the held one is what is missing.
    let pair = create_bookable_resource(&client).await;
    write(format!("UPDATE resources SET capacity = 2 WHERE id = '{pair}'")).await;
    write(book(pair, 1200, 1400)).await;
    write(hold(pair, 1200, 1400).1).await;
    assert_eq!(detail_of_refusal(pair, 1200, 1400).await["blocked_by"], "hold");

    // Closed time is nobody's hold or booking.
    assert!(detail_of_refusal(both, 500, 700).await.get("blocked_by").is_none());
}

#[tokio::test]
async fn several_holds_hold_and_commit_together_with_bound_parameters() {
    // MCP-K1 the way an SDK sends it: one prepared multi-row INSERT holds a kit across resources,
    // and one prepared multi-row INSERT books every hold. Bound parameters, not literals.
    let (addr, _tm) = start_test_server().await;
    let client = connect(addr, "test").await;
    let (body, lens) = (create_bookable_resource(&client).await, create_bookable_resource(&client).await);
    let (body, lens) = (body.to_string(), lens.to_string());
    let (h1, h2) = (Ulid::new().to_string(), Ulid::new().to_string());
    // The server clamps a far-future expiry to its own ceiling, so these holds are live without a
    // client clock.
    let expires = "32503680000000";

    let hold = client
        .prepare(r#"INSERT INTO holds (id, resource_id, start, "end", expires_at) VALUES ($1, $2, $3, $4, $5), ($6, $7, $8, $9, $10)"#)
        .await
        .unwrap();
    let params: [&(dyn ToSql + Sync); 10] =
        [&h1, &body, &"1200", &"1400", &expires, &h2, &lens, &"1200", &"1400", &expires];
    assert_eq!(client.execute(&hold, &params).await.unwrap(), 2);

    let (b1, b2) = (Ulid::new().to_string(), Ulid::new().to_string());
    let commit = client
        .prepare("INSERT INTO bookings (id, hold_id, label) VALUES ($1, $2, $3), ($4, $5, $6)")
        .await
        .unwrap();
    let params: [&(dyn ToSql + Sync); 6] = [&b1, &h1, &"body", &b2, &h2, &"lens"];
    assert_eq!(client.execute(&commit, &params).await.unwrap(), 2);

    for (rid, bid, label) in [(&body, &b1, "body"), (&lens, &b2, "lens")] {
        let holds = data_rows(&client, &format!("SELECT * FROM holds WHERE resource_id = '{rid}'")).await;
        assert!(holds.is_empty(), "every hold is consumed by its booking");
        let rows = data_rows(&client, &format!("SELECT * FROM bookings WHERE resource_id = '{rid}'")).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get(0), Some(bid.as_str()));
        assert_eq!((rows[0].get(2), rows[0].get(3)), (Some("1200"), Some("1400")), "the hold's span");
        assert_eq!(rows[0].get(4), Some(label));
    }
}

/// A client that repeats a commit after a dropped connection may be refused because the first one
/// booked, or because the hold ran out. It knows the ids it sent; one read by id settles which.
#[tokio::test]
async fn a_hold_and_its_booking_are_found_by_id_alone() {
    let (addr, _tm) = start_test_server().await;
    let client = connect(addr, "test").await;
    let rid = create_bookable_resource(&client).await;
    let (hold, booking, other) = (Ulid::new(), Ulid::new(), Ulid::new());
    client
        .batch_execute(&format!(
            r#"INSERT INTO bookings (id, resource_id, start, "end") VALUES ('{other}', '{rid}', 1500, 2000)"#
        ))
        .await
        .unwrap();
    let find = async |table: &str, id: Ulid| {
        // Prepared, so the announced columns are checked against the rows as well.
        let statement = client.prepare(&format!("SELECT * FROM {table} WHERE id = $1")).await.unwrap();
        let rows = client.query(&statement, &[&id.to_string()]).await.unwrap();
        rows.iter().map(|r| (r.get::<_, String>("id"), r.get::<_, String>("resource_id"))).collect::<Vec<_>>()
    };
    let only = |id: Ulid| vec![(id.to_string(), rid.to_string())];

    assert!(find("holds", hold).await.is_empty(), "nothing placed yet");
    client
        .batch_execute(&format!(
            r#"INSERT INTO holds (id, resource_id, start, "end", expires_at) VALUES ('{hold}', '{rid}', 1000, 1400, 32503680000000)"#
        ))
        .await
        .unwrap();
    assert_eq!(find("holds", hold).await, only(hold));
    assert!(find("bookings", hold).await.is_empty(), "a hold is not a booking");

    client
        .batch_execute(&format!("UPDATE holds SET booking_id = '{booking}' WHERE id = '{hold}'"))
        .await
        .unwrap();
    client
        .batch_execute(&format!("UPDATE holds SET booking_id = '{booking}' WHERE id = '{hold}'"))
        .await
        .expect_err("the repeat is refused: the hold is used up");
    assert!(find("holds", hold).await.is_empty(), "the hold became the booking");
    assert_eq!(find("bookings", booking).await, only(booking));
    assert!(find("holds", booking).await.is_empty(), "a booking is not a hold");
}

/// An id names one row, so a second condition next to it is a mistake. Dropping either one would
/// answer a question the caller did not ask.
#[tokio::test]
async fn an_id_with_any_other_condition_is_refused() {
    let (addr, _tm) = start_test_server().await;
    let client = connect(addr, "test").await;
    let (a, b) = (Ulid::new(), Ulid::new());

    for table in ["holds", "bookings"] {
        for condition in [
            format!("id = '{a}' AND resource_id = '{b}'"),
            format!("resource_id = '{b}' AND id = '{a}'"),
            format!("id = '{a}' AND id = '{b}'"),
            format!("id = '{a}' AND start >= 0"),
            format!("id > '{a}'"),
        ] {
            let refused = client.batch_execute(&format!("SELECT * FROM {table} WHERE {condition}")).await;
            assert!(refused.is_err(), "{table}: accepted `{condition}`");
        }
    }
}
