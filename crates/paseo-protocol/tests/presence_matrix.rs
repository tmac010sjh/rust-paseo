//! Presence contracts on complete public wire frames, not standalone serde values.
use paseo_protocol::{
    ClientMessage, ClientSessionMessage, DaemonMessage, DaemonSessionMessage, decode_client,
    decode_daemon, encode_client, encode_daemon,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Deserialize)]
struct Golden {
    fixtures: Vec<Fixture>,
}

#[derive(Deserialize)]
struct Fixture {
    schema: String,
    case: String,
    input: Value,
}

// The generated field type determines omission and nullability. Bounds on
// otherwise representable zero values come from the individual wire schemas.
enum Presence {
    Optional,
    OptionalNullable,
    Required,
    RequiredNullable,
    DefaultTrue,
}

enum Zero<M> {
    Allow(Value),
    // An incomplete object (e.g. a page without a limit) has no typed form.
    RejectWire(Value),
    // Some invalid values can also be constructed by a typed caller.
    RejectBoth(Value, fn(&mut M)),
}

type Field<M> = (&'static str, Presence, Zero<M>);

fn check<M: Serialize + PartialEq>(
    golden: &Golden,
    schema: &str,
    tag: &str,
    fields: &[Field<M>],
    decode: fn(&[u8]) -> serde_json::Result<M>,
    encode: fn(&M) -> serde_json::Result<Vec<u8>>,
) {
    use Presence::*;
    let case = format!("{tag}-populated-envelope");
    let base = &golden
        .fixtures
        .iter()
        .find(|f| f.schema == schema && f.case == case)
        .unwrap_or_else(|| panic!("{schema}/{case}: missing fixture"))
        .input;

    for &(path, ref presence, ref zero) in fields {
        let field = format!("{schema}/{tag} {path}");
        let (parent, key) = path.rsplit_once('/').unwrap();
        let valid = base
            .pointer(path)
            .unwrap_or_else(|| panic!("{field}: missing populated value"));
        let (zero_value, accept_zero) = match zero {
            Zero::Allow(v) => (v, true),
            Zero::RejectWire(v) | Zero::RejectBoth(v, _) => (v, false),
        };
        assert!(
            !valid.is_null() && valid != zero_value,
            "{field}: invalid seed"
        );
        let omittable = matches!(presence, Optional | OptionalNullable | DefaultTrue);
        let nullable = matches!(presence, RequiredNullable | OptionalNullable);
        for (state, value, accepted) in [
            ("missing", None, omittable),
            ("null", Some(&Value::Null), nullable),
            ("zero", Some(zero_value), accept_zero),
            ("valid", Some(valid), true),
        ] {
            let at = format!("{field} [{state}]");
            let mut frame = base.clone();
            let object = frame
                .pointer_mut(parent)
                .and_then(Value::as_object_mut)
                .unwrap_or_else(|| panic!("{at}: missing parent object"));
            if let Some(v) = value {
                object.insert(key.into(), v.clone());
            } else {
                object.remove(key);
            }

            let decoded = decode(&serde_json::to_vec(&frame).unwrap());
            if !accepted {
                assert!(decoded.is_err(), "{at}: decode accepted invalid input");
                if let ("zero", Zero::RejectBoth(_, set)) = (state, zero) {
                    let mut typed = decode(&serde_json::to_vec(base).unwrap())
                        .unwrap_or_else(|e| panic!("{at}: seed decode: {e}"));
                    set(&mut typed);
                    assert!(
                        serde_json::to_value(&typed).unwrap() == frame,
                        "{at}: wrong mutation"
                    );
                    assert!(
                        encode(&typed).is_err(),
                        "{at}: encode accepted invalid input"
                    );
                }
                continue;
            }

            // These populated goldens are already canonical. Only a missing
            // stripAnsi materializes a default; explicit false must survive.
            if value.is_none() && matches!(presence, DefaultTrue) {
                frame.pointer_mut(parent).unwrap()[key] = json!(true);
            }
            let message = decoded.unwrap_or_else(|e| panic!("{at}: decode: {e}"));
            let typed =
                serde_json::to_value(&message).unwrap_or_else(|e| panic!("{at}: serde: {e}"));
            let first = encode(&message).unwrap_or_else(|e| panic!("{at}: encode: {e}"));
            let wire: Value =
                serde_json::from_slice(&first).unwrap_or_else(|e| panic!("{at}: JSON: {e}"));
            for (stage, actual) in [("decoded", typed), ("encoded", wire)] {
                // pointer returns None for an absent key, unlike Value indexing.
                assert!(
                    actual.pointer(path) == frame.pointer(path),
                    "{at}: {stage} presence/value"
                );
                assert!(actual == frame, "{at}: {stage} changed surrounding frame");
            }
            let again = decode(&first).unwrap_or_else(|e| panic!("{at}: second decode: {e}"));
            assert!(
                again == message,
                "{at}: second decode changed typed message"
            );
            let second = encode(&again).unwrap_or_else(|e| panic!("{at}: second encode: {e}"));
            assert!(second == first, "{at}: second encode changed bytes");
        }
    }
}

#[test]
fn presence_matrix() {
    use Presence::*;
    use Zero::*;
    let golden: Golden = serde_json::from_str(include_str!("fixtures/golden.json")).unwrap();
    let client = |tag: &str, fields: &[Field<ClientMessage>]| {
        check(
            &golden,
            "ClientMessage",
            tag,
            fields,
            decode_client,
            encode_client,
        );
    };
    let daemon = |tag: &str, fields: &[Field<DaemonMessage>]| {
        check(
            &golden,
            "DaemonMessage",
            tag,
            fields,
            decode_daemon,
            encode_daemon,
        );
    };

    // One ordered test: the first failing direction/tag/pointer/state is stable.
    client(
        "hosts.update.request",
        &[
            ("/message/patch", Required, Allow(json!({}))),
            ("/message/patch/label", OptionalNullable, Allow(json!(""))),
            ("/message/patch/enabled", Optional, Allow(json!(false))),
            ("/message/patch/metadata", Optional, Allow(json!({}))),
        ],
    );
    client(
        "project.rename.request",
        &[("/message/customName", RequiredNullable, Allow(json!("")))],
    );
    client(
        "capture_terminal_request",
        &[
            ("/message/start", Optional, Allow(json!(0))),
            ("/message/stripAnsi", DefaultTrue, Allow(json!(false))),
        ],
    );
    client(
        "fetch_agents_request",
        &[
            // Both parents are optional, but only the filter can be empty.
            ("/message/filter", Optional, Allow(json!({}))),
            (
                "/message/filter/thinkingOptionId",
                OptionalNullable,
                Allow(json!("")),
            ),
            ("/message/page", Optional, RejectWire(json!({}))),
            (
                "/message/page/limit",
                Required,
                RejectBoth(json!(0), |frame| {
                    let ClientMessage::Session(session) = frame else {
                        unreachable!()
                    };
                    let ClientSessionMessage::FetchAgentsRequest(request) = &mut session.message
                    else {
                        unreachable!()
                    };
                    let paseo_protocol::Optional::Present(page) = &mut request.page else {
                        unreachable!()
                    };
                    page.limit = 0;
                }),
            ),
        ],
    );

    daemon(
        "hosts.list.response",
        &[
            (
                "/message/payload/subscriptionId",
                Optional,
                Allow(json!("")),
            ),
            (
                "/message/payload/directory/hosts",
                Required,
                Allow(json!([])),
            ),
            (
                "/message/payload/directory/hosts/0/error",
                RequiredNullable,
                RejectWire(json!({})),
            ),
            (
                "/message/payload/directory/hosts/0/error/code",
                Required,
                Allow(json!("")),
            ),
            (
                "/message/payload/directory/hosts/0/label",
                RequiredNullable,
                Allow(json!("")),
            ),
            (
                "/message/payload/directory/hosts/0/version",
                OptionalNullable,
                Allow(json!("")),
            ),
            (
                "/message/payload/directory/hosts/0/permissions",
                Optional,
                Allow(json!([])),
            ),
        ],
    );
    daemon(
        "agent.timeline.search.response",
        &[
            (
                "/message/payload/nextCursor",
                RequiredNullable,
                Allow(json!(0)),
            ),
            (
                "/message/payload/locations/0/seq",
                Required,
                Allow(json!(0)),
            ),
            (
                "/message/payload/locations/0/count",
                Optional,
                RejectBoth(json!(0), |frame| {
                    let DaemonMessage::Session(session) = frame else {
                        unreachable!()
                    };
                    let DaemonSessionMessage::AgentTimelineSearchResponse(response) =
                        &mut session.message
                    else {
                        unreachable!()
                    };
                    response.payload.locations[0].count = 0.into();
                }),
            ),
        ],
    );
}
