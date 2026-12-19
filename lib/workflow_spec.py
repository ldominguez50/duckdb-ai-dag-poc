"""Validate workflow YAML before compiling it to SQL."""

from typing import Annotated, Literal, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    StringConstraints,
    ValidationError,
    ValidationInfo,
    field_validator,
    model_validator,
)


Text = Annotated[str, StringConstraints(pattern=r"\S")]
Identifier = Annotated[str, StringConstraints(pattern=r"^[A-Za-z_][A-Za-z_0-9]*$")]
QualifiedIdentifier = Annotated[
    str,
    StringConstraints(pattern=r"^[A-Za-z_][A-Za-z_0-9]*(\.[A-Za-z_][A-Za-z_0-9]*)*$"),
]


class Spec(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)


class ScoreSpec(Spec):
    table: QualifiedIdentifier
    rubric: Text


class NodeSpec(Spec):
    routing: Literal["first_match", "fan_out"] = "first_match"


class SqlSpec(NodeSpec):
    kind: Literal["sql"]
    query: Text


class ResponseSpec(NodeSpec):
    context: dict[Identifier, str] | None = None
    derive: dict[Identifier, Text] | None = None
    response_context: list[Identifier] = Field(default_factory=list)
    revision: JsonValue = 1
    choices: dict[Text, dict[Text, str]] = Field(default_factory=dict)
    scores: dict[Text, ScoreSpec] = Field(default_factory=dict)

    @field_validator("scores")
    @classmethod
    def distinct_score_fields(
        cls, scores: dict[str, ScoreSpec], info: ValidationInfo
    ) -> dict[str, ScoreSpec]:
        duplicates = scores.keys() & info.data.get("choices", {}).keys()
        if duplicates:
            raise ValueError(
                f"Fields used in both choices and scores: {', '.join(sorted(duplicates))}"
            )
        return scores


class ExpressionSpec(ResponseSpec):
    kind: Literal["expression", "model"]
    expression: Text
    format: Literal["json", "value"] = "value"


class BackendSpec(ResponseSpec):
    # Custom backends can read their own settings from the node declaration.
    model_config = ConfigDict(extra="allow")

    input: Text | None = Field(default=None, validate_default=True)
    offline_macro: Identifier | None = Field(default=None, validate_default=True)

    @field_validator("input", "offline_macro")
    @classmethod
    def require_backend_input(cls, value: str | None, info: ValidationInfo) -> str | None:
        backend = (info.context or {}).get("backend")
        if value is None and (
            backend == "offline" or (backend == "live" and info.field_name == "input")
        ):
            raise ValueError(f"Field required for the {backend} backend")
        return value


class DecisionSpec(BackendSpec):
    kind: Literal["decision"]


class StructuredOutputSpec(BackendSpec):
    kind: Literal["structured_output", "record"]
    instructions: Text | None = None
    response_schema: dict[str, JsonValue] | None = Field(default=None, alias="schema")

    @model_validator(mode="after")
    def require_live_output_fields(self, info: ValidationInfo) -> Self:
        if (info.context or {}).get("backend") == "live":
            fields = {"instructions": self.instructions, "schema": self.response_schema}
            missing = [
                {"type": "missing", "loc": (name,), "input": None}
                for name, value in fields.items()
                if value is None
            ]
            if missing:
                raise ValidationError.from_exception_data(type(self).__name__, missing)
        return self


class EdgeSpec(Spec):
    source: Text = Field(alias="from")
    to: Text
    when: Text | None = None
    otherwise: bool = False

    @model_validator(mode="after")
    def require_condition_or_fallback(self) -> Self:
        if (self.when is not None) == self.otherwise or (
            self.when is None and "when" in self.model_fields_set
        ):
            raise ValueError("Each edge requires either a SQL predicate or otherwise: true")
        return self


class WorkflowSpec(Spec):
    version: Annotated[int, Field(ge=1, le=1)]
    dag_id: Text | None = None
    source: Text
    nodes: dict[
        Text,
        Annotated[
            SqlSpec | ExpressionSpec | DecisionSpec | StructuredOutputSpec,
            Field(discriminator="kind"),
        ],
    ]
    entry: Text
    outputs: Annotated[list[Text], Field(min_length=1)]
    edges: list[EdgeSpec]

    @field_validator("dag_id")
    @classmethod
    def require_dag_id_text(cls, dag_id: str | None) -> str:
        if dag_id is None:
            raise ValueError("Workflow dag_id must be a nonempty string")
        return dag_id

    @field_validator("entry", "outputs")
    @classmethod
    def require_existing_nodes(
        cls, value: str | list[str], info: ValidationInfo
    ) -> str | list[str]:
        names = [value] if isinstance(value, str) else value
        if "nodes" in info.data:
            unknown = set(names) - info.data["nodes"].keys()
            if unknown:
                raise ValueError(f"Unknown node names: {', '.join(sorted(unknown))}")
        return value
