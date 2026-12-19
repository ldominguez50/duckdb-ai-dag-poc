-- Demo-specific projections from the raw node output. The graph runner never decodes it.
CREATE OR REPLACE MACRO decision_value(payload, field, attribute) AS coalesce(
    (SELECT json_extract_string(answer.value, '$.' || attribute)
     FROM json_each(to_json(payload), '$.answers') AS answer
     WHERE json_extract_string(answer.value, '$.name') = field),
    variant_extract_string(payload, CASE WHEN attribute = 'confidence'
        THEN field || '_confidence' ELSE field END)
);

CREATE OR REPLACE MACRO summary_fields(payload) AS coalesce(
    try_cast(json_extract_string(to_json(payload), '$.choices[0].message.content') AS JSON)::VARIANT,
    payload
);

CREATE OR REPLACE MACRO ticket_handoff_rows() AS TABLE
WITH triage AS (
    SELECT * FROM inference WHERE dag_id = 'support_tickets'
), routing AS (
    SELECT run_id, row_id, profile,
           decision_value(response, 'team', 'choice') AS model_team,
           TRY_CAST(decision_value(response, 'team', 'confidence') AS DOUBLE) AS routing_confidence
    FROM triage WHERE node = 'classify'
), severity AS (
    SELECT run_id, row_id, profile,
           coalesce(variant_extract_string(node_context, 'assigned_team'), variant_extract_string(node_context, 'team')) AS assigned_team,
           coalesce(variant_extract_string(node_context, 'severity_rubric'), variant_extract_string(node_context, 'rubric')) AS severity_rubric,
           coalesce(variant_extract_string(node_context, 'severity_metric'), variant_extract_string(node_context, 'metric')) AS severity_metric,
           TRY_CAST(decision_value(response, 'severity_score', 'score') AS DOUBLE) AS severity_score,
           decision_value(response, 'severity_signal', 'choice') AS severity_signal
    FROM triage WHERE starts_with(node, 'severity_')
), handoff AS (
    SELECT run_id, row_id, profile, inferred_at, node_context, summary_fields(response) AS details
    FROM triage WHERE node = 'summarize'
)
SELECT handoff.row_id AS ticket_id, handoff.run_id, handoff.profile, t.account,
       model_team, routing_confidence, assigned_team, severity_score, severity_metric,
       severity_signal,
       CASE WHEN json_exists(to_json(handoff.node_context), '$.priority')
            THEN variant_extract_string(handoff.node_context, 'priority')
            ELSE rubric.priority END AS priority,
       variant_extract_string(details, 'issue') AS issue,
       variant_extract_string(details, 'impact') AS impact,
       variant_extract_string(details, 'evidence') AS evidence,
       variant_extract_string(details, 'next_step') AS next_step,
       handoff.inferred_at
FROM handoff JOIN routing USING (run_id, row_id, profile)
JOIN severity USING (run_id, row_id, profile)
LEFT JOIN support_tickets AS t ON t.ticket_id = handoff.row_id
LEFT JOIN severity_rubrics AS rubric
  ON rubric.rubric_id = severity.severity_rubric
 AND rubric.level = floor(severity_score + 0.5);

CREATE OR REPLACE VIEW ticket_inference AS
SELECT * FROM ticket_handoff_rows()
QUALIFY row_number() OVER (PARTITION BY ticket_id ORDER BY inferred_at DESC, run_id DESC, profile) = 1;

CREATE OR REPLACE MACRO ticket_incident_rows() AS TABLE
WITH assessment AS (
    SELECT row_id, run_id, profile,
           decision_value(response, 'relationship', 'choice') AS relationship,
           TRY_CAST(decision_value(response, 'relationship', 'confidence') AS DOUBLE) AS confidence
    FROM inference WHERE dag_id = 'support_incidents' AND node = 'assess_incident'
), guidance AS (
    SELECT row_id, run_id, profile, inferred_at, summary_fields(response) AS details,
           variant_extract_string(node_context, 'triage_run_id') AS triage_run_id
    FROM inference WHERE dag_id = 'support_incidents' AND node = 'write_incident_note'
)
SELECT row_id AS ticket_id, run_id, profile, relationship, confidence,
       CASE WHEN relationship = 'likely_related' AND confidence >= 0.80
            THEN variant_extract_string(details, 'incident_id') END AS incident_id,
       variant_extract_string(details, 'evidence') AS incident_evidence,
       variant_extract_string(details, 'agent_action') AS agent_action,
       inferred_at, triage_run_id
FROM assessment JOIN guidance USING (row_id, run_id, profile);

CREATE OR REPLACE VIEW ticket_incident_inference AS
SELECT * FROM ticket_incident_rows()
QUALIFY row_number() OVER (PARTITION BY ticket_id ORDER BY inferred_at DESC, run_id DESC, profile) = 1;
