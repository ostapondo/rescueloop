use rescueloop_core::{AnalysisRequest, Incident, IncidentKind};
use serde_json::json;
use std::{collections::HashSet, path::Path};

#[test]
fn synthetic_incidents_deserialize_and_pass_bounded_evidence_redaction() {
    let fixtures = [
        (
            include_str!("../../../tests/fixtures/incidents/native-crash.json"),
            IncidentKind::Crash,
            "event",
            json!("synthetic-access-violation"),
        ),
        (
            include_str!("../../../tests/fixtures/incidents/failed-process.json"),
            IncidentKind::AbnormalExit,
            "exit_code",
            json!(2),
        ),
        (
            include_str!("../../../tests/fixtures/incidents/docker-oom.json"),
            IncidentKind::OutOfMemory,
            "oom_killed",
            json!(true),
        ),
        (
            include_str!("../../../tests/fixtures/incidents/restart-loop.json"),
            IncidentKind::RestartLoop,
            "restart_loop",
            json!(true),
        ),
    ];
    let mut ids = HashSet::new();
    for (fixture, kind, field, expected) in fixtures {
        let incident: Incident = serde_json::from_str(fixture).unwrap();
        assert_eq!(incident.schema_version, 1);
        assert_eq!(incident.kind, kind);
        assert!(ids.insert(incident.id));
        assert!(
            incident
                .application
                .as_deref()
                .unwrap()
                .starts_with("synthetic-")
        );
        assert_eq!(incident.evidence[0].fields[field], expected);

        if kind == IncidentKind::Crash {
            assert!(incident.evidence[0].artifact.is_some());
            assert!(incident.evidence[0].fields.contains_key("private_home"));
            let context = incident.launch_context.as_ref().unwrap();
            assert!(context.arguments.is_some());
            assert!(context.working_directory.is_some());
        }

        let bounded = AnalysisRequest::bounded(incident, Vec::new());
        assert_eq!(bounded.incident.kind, kind);
        assert_eq!(bounded.evidence_assessment.retained_evidence, 1);
        assert_eq!(bounded.incident.evidence[0].fields[field], expected);
        assert!(bounded.incident.evidence[0].artifact.is_none());
        assert!(
            !bounded.incident.evidence[0]
                .fields
                .contains_key("private_home")
        );
        if kind == IncidentKind::Crash {
            assert_eq!(bounded.evidence_assessment.redacted_fields, 4);
            let context = bounded.incident.launch_context.unwrap();
            assert_eq!(context.executable, Path::new("synthetic-crash-app.exe"));
            assert!(context.arguments.is_none());
            assert!(context.working_directory.is_none());
        }
    }
}
