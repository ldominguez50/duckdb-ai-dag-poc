-- A transparent offline baseline. Routing reads ticket content, never expected_team.
CREATE OR REPLACE TEMP MACRO classify_support_ticket(ticket) AS (
    WITH text AS (
        SELECT lower(concat_ws(' ', variant_extract_string(ticket, 'subject'),
                                    variant_extract_string(ticket, 'message'))) AS content
    ),
    hits AS (
        SELECT
            regexp_matches(content, 'invoice|charged|refund|payment|vat|prorat') AS billing,
            regexp_matches(content, 'saml|sso|mfa|permission|invitation|sign.in') AS identity,
            regexp_matches(content, 'webhook|connector|api token|export to s3|delivery endpoint') AS integrations,
            regexp_matches(content, 'server error|503|p95|stalled job|outage|loading forever') AS reliability
        FROM text
    )
    SELECT struct_pack(
        team := CASE
            WHEN reliability THEN 'reliability'
            WHEN identity THEN 'identity'
            WHEN integrations THEN 'integrations'
            WHEN billing THEN 'billing'
            ELSE 'unclear'
        END,
        team_confidence := CASE
            WHEN billing::INT + identity::INT + integrations::INT + reliability::INT = 1 THEN 0.96
            WHEN billing OR identity OR integrations OR reliability THEN 0.61
            ELSE 0.30
        END::DOUBLE
    ) FROM hits
);

-- The offline summary extracts the opening issue and the latest verified update.
CREATE OR REPLACE TEMP MACRO summarize_support_ticket(ticket) AS (
    WITH details AS (
        SELECT variant_extract_string(ticket, 'message') AS body,
               coalesce(nullif(variant_extract_string(ticket, 'latest_update'), ''),
                        'No troubleshooting recorded yet.') AS latest
    ), evidence AS (
        SELECT *, regexp_extract(body, '\b(?:INV|WH|REQ|CON|EXP|JOB)-[A-Z0-9]+\b', 0) AS reference
        FROM details
    )
    SELECT struct_pack(
        issue := coalesce(nullif(regexp_extract(body, '^(.+?[.!?])(?:[[:space:]]+[A-Z]|$)', 1), ''),
                          variant_extract_string(ticket, 'subject')),
        impact := coalesce(nullif(variant_extract_string(ticket, 'business_impact'), ''), 'Impact is not yet confirmed.'),
        evidence := CASE WHEN reference <> '' AND NOT contains(latest, reference)
                         THEN latest || ' Customer reference: ' || reference || '.'
                         ELSE latest END,
        next_step := CASE variant_extract_string(ticket, 'priority')
            WHEN 'P1' THEN 'Start incident triage now. '
            WHEN 'P2' THEN 'Review this blocker promptly. '
            ELSE ''
        END || variant_extract_string(ticket, 'focus')
    ) FROM evidence
);

-- Teams interpret severity differently. These deterministic signals keep the demo runnable offline.
CREATE OR REPLACE TEMP MACRO assess_support_severity(ticket) AS (
    WITH inputs AS (
        SELECT variant_extract_string(ticket, 'assigned_team') AS team,
               lower(concat_ws(' ', variant_extract_string(ticket, 'subject'),
                                    variant_extract_string(ticket, 'message'),
                                    variant_extract_string(ticket, 'business_impact'))) AS content,
               coalesce(variant_extract_string(ticket, 'business_impact'), '') AS impact
    ), signals AS (
        SELECT CASE team
            WHEN 'Billing' THEN CASE
                WHEN regexp_matches(content, 'charged.*twice|two settled|duplicate charge') THEN 'duplicate_charge'
                WHEN regexp_matches(content, 'paused payment|blocked payment|cannot close') THEN 'payment_hold'
                WHEN regexp_matches(content, 'refund|credit|prorat|adjust') THEN 'billing_adjustment'
                ELSE 'impact_unconfirmed' END
            WHEN 'Identity & Access' THEN CASE
                WHEN regexp_matches(content, 'thirty|many users|all staff|entire organization') THEN 'many_users_blocked'
                WHEN regexp_matches(content, 'mfa|locked out') THEN 'account_recovery'
                WHEN regexp_matches(content, 'permission|cannot see|blank page') THEN 'isolated_permission'
                ELSE 'impact_unconfirmed' END
            WHEN 'Integrations' THEN CASE
                WHEN regexp_matches(content, 'fulfillment updates have stopped|downstream.*stopped') THEN 'downstream_workflow_stopped'
                WHEN regexp_matches(content, 'by hand|manual|workaround') THEN 'manual_workaround'
                WHEN impact <> '' THEN 'scheduled_backlog'
                ELSE 'impact_unconfirmed' END
            WHEN 'Platform Reliability' THEN CASE
                WHEN regexp_matches(content, 'stalled job|no jobs have completed') THEN 'critical_queue_stopped'
                WHEN regexp_matches(content, 'every region|http 503|unavailable across') THEN 'broad_unavailability'
                WHEN regexp_matches(content, 'p95|latency|delayed') THEN 'broad_degradation'
                ELSE 'impact_unconfirmed' END
            ELSE CASE
                WHEN impact = '' THEN 'missing_details'
                WHEN regexp_matches(content, 'deadline|time.sensitive') THEN 'urgent_blocker'
                ELSE 'conflicting_signals' END
        END AS signal FROM inputs
    )
    SELECT struct_pack(
        severity_score := CASE
            WHEN signal IN ('broad_unavailability', 'critical_queue_stopped') THEN 3.0
            WHEN signal IN ('duplicate_charge', 'payment_hold', 'many_users_blocked',
                            'downstream_workflow_stopped', 'broad_degradation', 'urgent_blocker') THEN 2.0
            WHEN signal IN ('impact_unconfirmed', 'missing_details') THEN 0.0
            ELSE 1.0
        END::DOUBLE,
        severity_signal := signal
    ) FROM signals
);

CREATE OR REPLACE TEMP MACRO assess_ticket_incident(ticket) AS (
    WITH evidence AS (
        SELECT variant_extract_string(ticket, 'candidate_incident') AS incident,
               lower(concat_ws(' ', variant_extract_string(ticket, 'subject'),
                                    variant_extract_string(ticket, 'message'),
                                    variant_extract_string(ticket, 'latest_update'))) AS content,
               lower(variant_extract_string(ticket, 'symptom')) AS symptom,
               lower(variant_extract_string(ticket, 'error_code')) AS error_code
    ), assessment AS (
        SELECT CASE
            WHEN incident IS NULL THEN 'insufficient_evidence'
            WHEN contains(content, symptom) AND contains(content, error_code) THEN 'likely_related'
            WHEN regexp_matches(content, 'http [0-9]{3}') AND NOT contains(content, error_code)
                 THEN 'different_symptom'
            ELSE 'insufficient_evidence'
        END AS relationship FROM evidence
    )
    SELECT struct_pack(
        relationship := relationship,
        relationship_confidence := CASE relationship
            WHEN 'likely_related' THEN 0.95 WHEN 'different_symptom' THEN 0.92 ELSE 0.65 END::DOUBLE
    ) FROM assessment
);

CREATE OR REPLACE TEMP MACRO write_ticket_incident_note(ticket) AS (
    WITH details AS (
        SELECT variant_extract_string(ticket, 'candidate_incident') AS incident,
               variant_extract_string(ticket, 'verified_update') AS verified_update,
               variant_extract_string(ticket, 'relationship') AS relationship,
               try_cast(variant_extract(ticket, 'relationship_confidence') AS DOUBLE) AS confidence
    )
    SELECT struct_pack(
        incident_id := CASE WHEN relationship = 'likely_related' AND confidence >= 0.80 THEN incident END,
        evidence := CASE
            WHEN incident IS NULL THEN 'No active incident is listed for this queue.'
            WHEN relationship = 'likely_related' AND confidence >= 0.80 THEN verified_update
            WHEN relationship = 'different_symptom' THEN 'The ticket reports a different error from the active incident.'
            ELSE 'The ticket and the active incident do not share enough verified symptoms.'
        END,
        agent_action := CASE
            WHEN relationship = 'likely_related' AND confidence >= 0.80
                THEN 'Compare the ticket reference against ' || incident || ' and follow the incident updates.'
            ELSE 'Continue independent triage and capture the failing request and timestamp.'
        END
    ) FROM details
);
