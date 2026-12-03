from __future__ import annotations

from dataclasses import dataclass
from difflib import get_close_matches
from pathlib import Path
import re
from typing import Any, Type

from cerberus import Validator, errors as cerberus_errors
from ruamel.yaml import YAML
from ruamel.yaml.error import MarkedYAMLError, YAMLError
from ruamel.yaml.comments import CommentedMap, CommentedSeq
from ruamel.yaml.constructor import RoundTripConstructor, SafeConstructor


class ConfigError(Exception):
    """Base exception for configuration errors."""

    def __init__(
            self, summary: str, *, config_path: Path | None = None, details: str | None = None,
            line: int | None = None, column: int | None = None, messages: list[str] | None = None,
            validation_messages: list[ConfigValidationMessage] | None = None, ):
        super().__init__(summary)

        self.summary = summary
        self.config_path = config_path
        self.details = details
        self.line = line
        self.column = column
        self.messages = messages or []
        self.validation_messages = validation_messages or []

    def __str__(self) -> str:
        parts = [self.summary]

        if self.config_path:
            parts.append(f"File: {self.config_path}")

        if self.line is not None:
            location = f"Line {self.line}"
            if self.column is not None:
                location += f", column {self.column}"
            parts.append(location)

        if self.messages:
            parts.extend(self.messages)

        if self.details:
            parts.append(f"Details:\n{self.details}")

        return "\n\n".join(parts)


class ConfigFileError(ConfigError):
    """Configuration file could not be found or read."""


class ConfigIncludeError(ConfigError):
    """Former include-loading error type; custom include tags are unsupported."""


class ConfigSyntaxError(ConfigError):
    """The YAML document contains invalid syntax."""


class ConfigValidationError(ConfigError):
    """The document does not conform to the supplied schema."""


@dataclass(frozen=True, slots=True)
class ConfigValidationMessage:
    """User-facing configuration validation result."""

    section: str
    message: str
    location: str
    suggestion: str = ""
    details: str = ""
    line: int | None = None
    column: int | None = None
    config_path: Path | None = None


class _ConfigurationConstructor(RoundTripConstructor):
    """Reject unsupported tags while retaining YAML source locations."""


_ConfigurationConstructor.add_constructor(None, SafeConstructor.construct_undefined)


def _parse_ruamel_yaml(text: str) -> Any:
    """Parse YAML 1.2 without custom tags or duplicate keys.

    Args:
        text: Complete YAML source.

    Returns:
        Parsed YAML tree with source-position metadata.
    """
    parser = YAML(typ="rt")
    parser.version = (1, 2)
    parser.allow_duplicate_keys = False
    parser.Constructor = _ConfigurationConstructor
    return parser.load(text)


class ConfigLoader:
    """Read YAML and provide user-friendly schema validation."""

    def __init__(
            self, schema: dict[str, Any] | None = None,
            error_modifications: list[dict[str, Any]] | None = None,
            validator_class: Type[Validator] = Validator, ):
        self.schema = schema
        self.validator_class = validator_class
        self.error_modifications = (
            error_modifications if error_modifications is not None else ERROR_MODIFICATION_RULES)

        self._validate_error_rules()

    @staticmethod
    def _validate_yaml_indentation(
            text: str, config_path: Path | None = None, ) -> None:
        """Enforce project YAML indentation rules.

        Tabs are not allowed and indentation must use an even number of
        spaces. Violations are reported as ``ConfigSyntaxError`` so file-based
        and in-memory validation share the same user-facing error model.
        """
        for line_number, line in enumerate(text.splitlines(), start=1):
            if not line.strip():
                continue

            leading_whitespace = line[:len(line) - len(line.lstrip())]

            if "\t" in leading_whitespace:
                raise ConfigSyntaxError("YAML indentation is invalid.", config_path=config_path,
                    line=line_number, column=1,
                    messages=["Use spaces only for indentation; tabs are not allowed."],
                    details=line.rstrip(), )

            leading_spaces = len(leading_whitespace)

            if leading_spaces % 2 != 0:
                raise ConfigSyntaxError("YAML indentation is invalid.", config_path=config_path,
                    line=line_number, column=leading_spaces + 1,
                    messages=[f"Line {line_number} uses {leading_spaces} leading spaces. "
                              "Indentation must be in multiples of 2 spaces."],
                    details=line.rstrip(), )

    def read(
            self, config_file: Path | str, allow_unknown: bool = False,
            root_node: str | None = None, block_descriptor: str | None = None,
            normalize: bool = False, ) -> dict[str, Any]:
        """Read, parse, and validate a YAML configuration file.

        This is the normal application-startup interface. File I/O is handled
        here; YAML convention checks, parsing, and schema validation are shared
        with ``validate_text()``.

        Args:
            config_file: YAML configuration file.
            allow_unknown: Whether unknown fields are accepted.
            root_node: Optional root used for logical error descriptions.
            block_descriptor: Optional field used to identify a logical block.
            normalize: Apply Cerberus normalization and defaults.

        Returns:
            Parsed and validated configuration, normalized when requested.

        Raises:
            ConfigFileError: If the file cannot be read.
            ConfigSyntaxError: If YAML syntax is invalid.
            ConfigValidationError: If schema validation fails.
        """
        config_path = Path(config_file)

        if not config_path.is_file():
            raise ConfigFileError("Configuration file was not found.", config_path=config_path, )

        try:
            text = config_path.read_text(encoding="utf-8")
        except (OSError, UnicodeError) as exc:
            raise ConfigFileError("The configuration file could not be read.",
                config_path=config_path, details=str(exc), ) from exc

        return self.validate_text(text, config_path=config_path, allow_unknown=allow_unknown,
            root_node=root_node, block_descriptor=block_descriptor, normalize=normalize, )

    def read_yaml(
            self, config_file: Path | str, ) -> dict[str, Any]:
        """Read and parse YAML without applying schema validation.

        This interface is useful for recovery editors that must display and
        edit a configuration even when it does not satisfy the application
        schema.

        Args:
            config_file: YAML file to read.

        Returns:
            Parsed YAML mapping.

        Raises:
            ConfigFileError: If the file cannot be found or read.
            ConfigSyntaxError: If the YAML syntax is invalid or the root is
                not a mapping.
        """
        config_path = Path(config_file)

        if not config_path.is_file():
            raise ConfigFileError("Configuration file was not found.", config_path=config_path, )

        try:
            text = config_path.read_text(encoding="utf-8")
        except (OSError, UnicodeError) as exc:
            raise ConfigFileError("The configuration file could not be read.",
                config_path=config_path, details=str(exc), ) from exc

        return self.parse_yaml(text, config_path=config_path, )

    def validate_text(
            self, text: str, *, config_path: Path | str | None = None, allow_unknown: bool = False,
            root_node: str | None = None, block_descriptor: str | None = None,
            normalize: bool = False, ) -> dict[str, Any]:
        """Parse and validate YAML source text.

        This is the in-memory counterpart to ``read()``. It applies the same
        project indentation rules, YAML parsing, error translation, and schema
        validation without requiring a temporary file.

        Args:
            text: Complete YAML source text.
            config_path: Optional source path used for user-facing error messages.
            allow_unknown: Whether unknown fields are accepted.
            root_node: Optional root used for logical error descriptions.
            block_descriptor: Optional field used to identify a logical block.
            normalize: Apply Cerberus normalization and defaults.

        Returns:
            Parsed and validated configuration, normalized when requested.

        Raises:
            ConfigSyntaxError: If YAML syntax or project indentation is invalid.
            ConfigValidationError: If schema validation fails.
        """
        resolved_path = (Path(config_path) if config_path is not None else None)

        try:
            config = self.parse_yaml(text, config_path=resolved_path, )
            return self.validate(config, config_path=resolved_path, allow_unknown=allow_unknown,
                root_node=root_node, block_descriptor=block_descriptor, normalize=normalize, )
        except (ConfigSyntaxError, ConfigValidationError) as exc:
            # A missing space after a mapping colon may be parsed as a valid
            # scalar, so the parser alone cannot always explain the failure.
            hint = self._missing_mapping_space_error(text, resolved_path)
            if hint is not None:
                raise hint from exc
            raise

    @staticmethod
    def _missing_mapping_space_error(
            text: str, config_path: Path | None) -> ConfigSyntaxError | None:
        """Diagnose an apparent ``key:value`` mapping typo after validation fails.

        Only inspect the start of a YAML line (optionally a list mapping item),
        not arbitrary colons in values or comments. A colon within a plain
        mapping key (for example, ``geyser:height: 0``) is valid YAML and must
        not trigger this diagnostic. URL schemes are also excluded.
        This is a diagnostic heuristic, not an additional YAML syntax rule.
        """
        pattern = re.compile(r"^(\s*(?:-\s+)?)([A-Za-z_][A-Za-z0-9_.-]*):(?!\s|$)(\S.*)$")
        for line_number, line in enumerate(text.splitlines(), start=1):
            match = pattern.match(line)
            if match is None:
                continue
            prefix, key, remainder = match.groups()
            if remainder.startswith("//"):
                continue  # http://, https://, or another URI scheme
            if re.search(r":(?:[ \t]|$)", remainder):
                # A later colon is the actual YAML key/value separator.
                # Example: 'geyser:height: 0' defines key 'geyser:height'.
                continue
            column = len(prefix) + len(key) + 2  # first character after ':', 1-based
            return ConfigSyntaxError(
                "Possible missing space after a YAML mapping colon.",
                config_path=config_path, line=line_number, column=column,
                messages=[f"Add a space after '{key}:' (for example, "
                          f"'{key}: {remainder}')."],
                details=line.rstrip(),
            )
        return None

    def parse_yaml(
            self, text: str, *, config_path: Path | str | None = None, ) -> dict[str, Any]:
        """Parse YAML source text without applying schema validation.

        Args:
            text: YAML source text.
            config_path: Optional source path used for user-facing error messages.

        Returns:
            Parsed YAML mapping.

        Raises:
            ConfigSyntaxError: If YAML syntax is invalid or the root is not a
                mapping.
        """
        resolved_path = (Path(config_path) if config_path is not None else None)

        self._validate_yaml_indentation(text, resolved_path)

        try:
            loaded = _parse_ruamel_yaml(text)

        except MarkedYAMLError as exc:
            # Ruamel distinguishes the beginning of a construct (context_mark)
            # from where the parser finally gave up (problem_mark). For an
            # unclosed quoted scalar, the latter is typically EOF; the former
            # points directly to the opening quote.
            context = exc.context or ""
            problem_text = exc.problem or str(exc)
            quoted_scalar = "while scanning a quoted scalar" in context
            unexpected_end = "unexpected end of stream" in problem_text
            mark = (exc.context_mark if quoted_scalar and unexpected_end
                    and exc.context_mark is not None else exc.problem_mark)

            if quoted_scalar and unexpected_end:
                # The context mark is a parser-supplied position, not a guess
                # based on counting quotes. Identify the delimiter at that mark.
                quote = None
                if mark is not None and mark.line < len(text.splitlines()):
                    source_line = text.splitlines()[mark.line]
                    if 0 <= mark.column < len(source_line):
                        candidate = source_line[mark.column]
                        if candidate in ("'", '"'):
                            quote = candidate
                kind = ("double" if quote == '"' else "single" if quote == "'" else None)
                problem = (f"Unclosed {kind}-quoted string."
                           if kind else "Quoted text is not terminated correctly.")
                suggestion = (f"Add the missing closing {quote} or remove the opening quote."
                              if quote else "Check for a missing closing quote.")
            else:
                # Include both parts so a contextual rule can take precedence
                # over a generic end-of-stream rule.
                problem, suggestion = self._translate_yaml_error(
                    " ".join(part for part in (context, problem_text) if part))

            line = mark.line + 1 if mark is not None else None
            column = mark.column + 1 if mark is not None else None
            raise ConfigSyntaxError(f"YAML syntax error: {problem}", config_path=resolved_path,
                line=line, column=column, messages=[suggestion], details=str(exc), ) from exc

        except YAMLError as exc:
            problem, suggestion = self._translate_yaml_error(str(exc))

            raise ConfigSyntaxError(f"YAML syntax error: {problem}", config_path=resolved_path,
                messages=[suggestion], details=str(exc), ) from exc

        config = loaded if loaded is not None else {}

        if not isinstance(config, dict):
            raise ConfigSyntaxError("The configuration root must be a YAML mapping.",
                config_path=resolved_path,
                messages=["The document must contain top-level 'key: value' settings."],
                details=f"Found root value: {config!r}", )

        return config

    def validate(
            self, config: dict[str, Any], *, config_path: Path | str | None = None,
            allow_unknown: bool = False, root_node: str | None = None,
            block_descriptor: str | None = None, normalize: bool = False, ) -> dict[str, Any]:
        """Validate an already-parsed configuration document.

        This is the public validation interface used by editors and other
        callers that already hold an in-memory YAML document.

        Args:
            config: Parsed configuration mapping.
            config_path: Optional source path used in error messages.
            allow_unknown: Whether unknown fields are accepted.
            root_node: Optional root used for logical error descriptions.
            block_descriptor: Optional field used to identify a logical block.
            normalize: Apply Cerberus normalization and defaults.

        Returns:
            The original configuration, or its normalized form when requested.

        Raises:
            ConfigValidationError: If the document fails schema validation.
            TypeError: If ``config`` is not a dictionary.
        """
        if not isinstance(config, dict):
            raise TypeError("Configuration validation requires a dictionary.")

        if self.schema is None:
            return config

        resolved_path = (Path(config_path) if config_path is not None else None)

        validator = self.validator_class(self.schema, allow_unknown=allow_unknown, )

        is_valid = validator.validate(config, normalize=normalize, )

        if not is_valid:
            validation_messages = self._format_validation_errors(validator, config,
                                                                 root_node=root_node,
                                                                 block_descriptor=block_descriptor,
                                                                 config_path=resolved_path, )

            raise ConfigValidationError("The configuration contains validation errors.",
                                        config_path=resolved_path,
                                        validation_messages=validation_messages, )

        if normalize:
            normalized = validator.document
            return (dict(normalized) if normalized is not None else {})

        return config

    def _format_validation_errors(
            self, validator: Validator, data: dict[str, Any], *, root_node: str | None,
            block_descriptor: str | None, config_path: Path | None = None,
            ) -> list[ConfigValidationMessage]:
        """Convert Cerberus validation failures into actionable user messages."""
        messages: list[ConfigValidationMessage] = []

        # Diagnose only genuine unknown keys, using the same explicit field
        # structure that Cerberus validates. Dynamic dictionary keys are not
        # treated as fixed schema keywords.
        errors = list(self._iter_actionable_errors(validator._errors))
        enhancements = self._unknown_key_diagnostics(data, config_path=config_path)
        misplaced_parents = {
            parent for _path, (_message, parent) in enhancements.items() if parent is not None
        }

        for error in errors:
            path = tuple(str(part) for part in error.document_path)
            if path in misplaced_parents and self._get_value_from_path(data, list(path)) is None:
                # The empty parent is a consequence of the displaced child.
                continue

            field_name = (path[-1] if path else "configuration")
            section = (path[0] if path else "Configuration")
            cerberus_rule = ("unknown" if error.code == cerberus_errors.UNKNOWN_FIELD.code
                             else error.rule or "")

            enhanced = (enhancements.pop(path, None)
                        if cerberus_rule == "unknown" else None)
            if enhanced is not None:
                messages.append(enhanced[0])
                continue

            # Cerberus custom ``check_with`` errors carry their explanation in
            # ``info`` while their document path points at the enclosing mapping.
            # Preserve the offending PARAMETERS key as the diagnostic location.
            custom_messages = self._custom_error_messages(error)
            parameter_message = next(
                (message for message in custom_messages
                 if re.search(r"PARAMETERS key '([^']+)'", message)), None)
            if parameter_message is not None:
                match = re.search(r"PARAMETERS key '([^']+)'", parameter_message)
                step_id = match.group(1)
                key_path = (*path, step_id) if path[-1:] == ("PARAMETERS",) else path
                line, column, source_path = self._source_location(
                    data, key_path, config_path=config_path)
                # A custom check error has no useful scalar value to display.
                messages.append(ConfigValidationMessage(
                    section=section, message=parameter_message,
                    location=self._describe_location(
                        data, list(key_path), root_node=root_node,
                        block_descriptor=block_descriptor),
                    line=line, column=column, config_path=source_path))
                continue

            if custom_messages:
                # Other domain-specific checks should also retain their own
                # messages rather than being replaced by "setting is not valid".
                problem, suggestion = "; ".join(custom_messages), ""
            else:
                problem, suggestion = self._translate_cerberus_error(
                    field_name=field_name, path=list(path), cerberus_rule=cerberus_rule,
                    constraint=error.constraint, found_value=error.value)
                if (cerberus_rule in {"min", "max"} and self._find_translation_rule(
                        source="cerberus", error_text="", field_name=field_name,
                        path=list(path), cerberus_rule=cerberus_rule) is None):
                    bounds = self._error_schema_rules(validator, error)
                    if "min" in bounds and "max" in bounds:
                        suggestion = (f"Enter a value between {bounds['min']} and "
                                      f"{bounds['max']}, inclusive.")

            location = self._describe_location(data, list(path), root_node=root_node,
                block_descriptor=block_descriptor, )

            details = self._format_user_details(error)
            line, column, source_path = self._source_location(data, error.document_path,
                                                               config_path=config_path)

            messages.append(
                ConfigValidationMessage(section=section, message=problem, location=location,
                    suggestion=suggestion, details=details, line=line, column=column,
                    config_path=source_path, ))

        return messages

    @staticmethod
    def _custom_error_messages(error: Any) -> list[str]:
        """Extract user-authored Cerberus check messages without dumping values.

        Args:
            error: Cerberus validation error, potentially with nested ``info``.

        Returns:
            Explicit custom-check messages, or an empty list when absent.
        """
        if error.code != cerberus_errors.CUSTOM.code:
            return []

        def strings(value: Any):
            if isinstance(value, str):
                yield value
            elif isinstance(value, (tuple, list)):
                for item in value:
                    yield from strings(item)

        # A custom _error(field, message) stores message in ``info``.
        return [message for message in strings(getattr(error, "info", ()))
                if message.strip()]

    @staticmethod
    def _schema_keyword_paths(schema: dict, prefix: tuple[str, ...] = ()) -> dict[tuple[str, ...], dict]:
        """Index fixed Cerberus mapping keys; ignore arbitrary keys/valuesrules.

        A nested ``schema`` under a dictionary field describes its children.
        A list's item schema is deliberately not indexed: list indices and
        dynamic mappings do not have fixed keyword positions.
        """
        result: dict[tuple[str, ...], dict] = {}
        for key, rules in schema.items():
            if not isinstance(key, str) or not isinstance(rules, dict):
                continue
            path = (*prefix, key)
            result[path] = rules
            nested = rules.get("schema")
            if (isinstance(nested, dict) and rules.get("type") in (None, "dict")
                    and "valuesrules" not in rules and "keysrules" not in rules):
                result.update(ConfigLoader._schema_keyword_paths(nested, path))
        return result

    def _unknown_key_diagnostics(
            self, data: dict[str, Any], *, config_path: Path | None,
            ) -> dict[tuple[str, ...], tuple[ConfigValidationMessage, tuple[str, ...] | None]]:
        """Explain schema-unknown keys without changing what Cerberus accepts.

        Only keys in fixed-schema dictionaries participate. A misplaced key is
        suggested only if its name uniquely identifies a schema location;
        indentation is suggested only for an existing empty parent mapping.
        """
        if not isinstance(self.schema, dict):
            return {}
        known = self._schema_keyword_paths(self.schema)
        result: dict[tuple[str, ...], tuple[ConfigValidationMessage, tuple[str, ...] | None]] = {}

        def visit(mapping: dict, parent: tuple[str, ...]) -> None:
            siblings = {path[-1] for path in known if path[:-1] == parent}
            for key, value in mapping.items():
                if not isinstance(key, str):
                    continue
                path = (*parent, key)
                if path in known:
                    rules = known[path]
                    if (isinstance(value, dict) and rules.get("type") in (None, "dict")
                            and isinstance(rules.get("schema"), dict)):
                        visit(value, path)
                    continue
                # Do not inspect unvalidated/dynamic mappings. Such keys can be
                # arbitrary identifiers, not mistakes in the YAML vocabulary.
                if not siblings:
                    continue

                replacement = get_close_matches(key, sorted(siblings), n=1, cutoff=0.8)
                expected = None
                empty_parent = None
                if not replacement:
                    matches = [candidate for candidate in known
                               if candidate[-1] == key and candidate != path]
                    if len(matches) == 1:
                        expected = matches[0]
                        potential_parent = expected[:-1]
                        # Give an explicit indentation fix only when the parent
                        # is present but empty and the field is one level too high.
                        if (potential_parent[:-1] == parent and
                                self._get_value_from_path(data, list(potential_parent)) is None and
                                potential_parent in known):
                            empty_parent = potential_parent

                if replacement:
                    correct = replacement[0]
                    problem = f"Unknown setting '{key}'. Did you mean '{correct}'?"
                    suggestion = f"Rename '{key}' to '{correct}' at this location."
                elif expected:
                    destination = ".".join(expected)
                    problem = f"Setting '{key}' is in the wrong location."
                    suggestion = f"Move '{key}' under '{'.'.join(expected[:-1])}' (expected path: {destination})."
                    if empty_parent is not None:
                        suggestion += " Indent it to be a child of that section."
                else:
                    continue

                line, column, source = self._source_location(data, path, config_path=config_path)
                result[path] = (ConfigValidationMessage(
                    section=path[0], message=problem,
                    location=self._format_human_readable_path(list(path)),
                    suggestion=suggestion, line=line, column=column, config_path=source,
                ), empty_parent)

        visit(data, ())
        return result

    @staticmethod
    def _source_location(
            data: dict[str, Any], path: tuple | list, *, config_path: Path | None,
            ) -> tuple[int | None, int | None, Path | None]:
        """Locate a Cerberus document path in the original Ruamel YAML tree.

        Existing mapping fields point to the key (including null values).
        Sequence elements point to their dash/item position. A missing required
        field points to its containing mapping; without source marks the location
        remains unknown rather than inventing a line number.

        Source coordinates are 1-based.
        """
        current: Any = data
        source_path = config_path
        mark = getattr(getattr(current, "lc", None), "line", None)
        col = getattr(getattr(current, "lc", None), "col", None)
        location = (mark, col) if mark is not None else None

        for part in path:
            if isinstance(current, CommentedMap):
                if part not in current:
                    # Required field not present: identify the parent mapping.
                    break
                try:
                    location = current.lc.key(part)
                except (KeyError, TypeError, AttributeError):
                    pass
                current = current[part]
            elif isinstance(current, CommentedSeq):
                try:
                    index = int(part)
                    location = current.lc.item(index)
                    current = current[index]
                except (ValueError, IndexError, KeyError, TypeError, AttributeError):
                    break
            else:
                break
        if location is None:
            return None, None, source_path
        line, column = location
        return (line + 1 if line is not None else None,
                column + 1 if column is not None else None, source_path)

    @classmethod
    def _iter_actionable_errors(cls, errors):
        """Yield the deepest Cerberus errors, skipping generic parent wrappers."""
        for error in errors:
            child_errors = getattr(error, "child_errors", None) or ()
            if child_errors and error.rule not in {"anyof", "oneof", "allof", "noneof"}:
                yield from cls._iter_actionable_errors(child_errors)
            else:
                yield error

    @staticmethod
    def _error_schema_rules(validator: Validator, error: Any) -> dict:
        """Resolve the rule mapping through Cerberus's schema path when possible.

        Dynamic mappings use ``valuesrules`` and sequences use ``schema`` or
        ``items``. If a schema reference cannot be resolved, retain the single
        bound supplied by the validation error instead of guessing.
        """
        current = validator.schema
        try:
            for part in error.schema_path[:-1]:
                current = current[part]
        except (KeyError, IndexError, TypeError):
            return {}
        return current if isinstance(current, dict) else {}

    def _translate_yaml_error(
            self, error_text: str, ) -> tuple[str, str]:
        """Translate a YAML parser error into a clearer explanation."""
        rule = self._find_translation_rule(source="yaml", error_text=error_text, )

        if rule is not None:
            return rule["problem"], rule["suggestion"]

        return (error_text, "Check the YAML syntax near the reported line and column.",)

    def _translate_cerberus_error(
            self, *, field_name: str, path: list[str], cerberus_rule: str, constraint: Any,
            found_value: Any, ) -> tuple[str, str]:
        """Translate a structured Cerberus error."""
        rule = self._find_translation_rule(source="cerberus", error_text="", field_name=field_name,
                                           path=path, cerberus_rule=cerberus_rule, )

        if rule is not None:
            problem = rule["problem"].format(field_name=field_name, found_value=found_value,
                                             constraint=constraint, )
            suggestion = rule["suggestion"].format(field_name=field_name, found_value=found_value,
                                                   constraint=constraint, )
            return problem, suggestion

        return self._default_cerberus_translation(field_name=field_name,
                                                  cerberus_rule=cerberus_rule,
                                                  constraint=constraint, found_value=found_value, )

    def _default_cerberus_translation(
            self, *, field_name: str, cerberus_rule: str, constraint: Any, found_value: Any, ) -> \
            tuple[str, str]:
        """Return a concise translation for standard Cerberus rules."""
        if cerberus_rule == "required":
            return (f"The required setting '{field_name}' is missing.",
                    f"Add '{field_name}: <value>' to this section.",)

        if cerberus_rule == "nullable":
            return (f"The setting '{field_name}' cannot be empty.",
                    f"Provide a value for '{field_name}'.",)

        if cerberus_rule in {"min", "max"}:
            bound = "minimum" if cerberus_rule == "min" else "maximum"
            direction = "below" if cerberus_rule == "min" else "above"
            required = "at least" if cerberus_rule == "min" else "at most"
            return (
                f"The value {found_value!r} for '{field_name}' is out of range "
                f"({direction} the {bound} of {constraint}).",
                f"Enter a value of {required} {constraint}.",
            )

        if cerberus_rule == "type":
            types = constraint if isinstance(constraint, (list, tuple)) else [constraint]
            descriptions = [self._describe_expected_type(str(item)) for item in types]
            human_type = " or ".join(item[0] for item in descriptions)
            type_suggestion = (descriptions[0][1] if len(descriptions) == 1
                               else f"Enter {human_type}.")

            return (f"The value {found_value!r} for '{field_name}' must be {human_type}.", type_suggestion,)

        if cerberus_rule == "allowed":
            allowed_values = self._format_constraint_values(constraint)

            return (f"The value {found_value!r} is not allowed for "
                    f"'{field_name}'.", f"Use one of these values: {allowed_values}.",)

        if cerberus_rule == "dependencies":
            if isinstance(constraint, dict):
                conditions = "; ".join(
                    f"'{key}' must be {self._format_constraint_values(values)}"
                    for key, values in constraint.items())
                return (f"The dependencies for '{field_name}' are not satisfied.",
                        f"Check these required conditions: {conditions}.")
            dependencies = self._format_constraint_values(constraint)
            return (f"The setting '{field_name}' requires {dependencies}.",
                    f"Provide the required settings or remove '{field_name}'.")

        if cerberus_rule in {"minlength", "maxlength"}:
            unit = "characters" if isinstance(found_value, str) else "items"
            count = len(found_value)
            minimum = cerberus_rule == "minlength"
            bound = "minimum" if minimum else "maximum"
            required = "at least" if minimum else "at most"
            return (f"The value for '{field_name}' contains {count} {unit}; "
                    f"the {bound} is {constraint}.",
                    f"Provide {required} {constraint} {unit}.")

        if cerberus_rule == "empty":
            return (f"The value for '{field_name}' cannot be empty.",
                    "Provide a nonempty value.")
        if cerberus_rule == "regex":
            return (f"The value {found_value!r} for '{field_name}' does not match the required format.",
                    f"Use a value matching the pattern {constraint!r}.")
        if cerberus_rule == "items":
            return (f"The '{field_name}' list must contain exactly {len(constraint)} items; "
                    f"found {len(found_value)}.",
                    f"Provide exactly {len(constraint)} items in the required order.")
        if cerberus_rule == "excludes":
            excluded = self._format_constraint_values(constraint)
            return (f"The setting '{field_name}' conflicts with {excluded}.",
                    "Remove the conflicting setting or use a permitted combination.")
        if cerberus_rule == "forbidden":
            return (f"The value {found_value!r} for '{field_name}' contains or is a prohibited value.",
                    f"Avoid these values: {self._format_constraint_values(constraint)}.")
        if cerberus_rule == "contains":
            return (f"The value for '{field_name}' is missing required members.",
                    f"Include all required members: {self._format_constraint_values(constraint)}.")
        if cerberus_rule == "readonly":
            return (f"The setting '{field_name}' is read-only.",
                    "Remove this setting from the configuration.")
        if cerberus_rule in {"anyof", "oneof", "allof", "noneof"}:
            requirements = {"anyof": "at least one", "oneof": "exactly one",
                            "allof": "all", "noneof": "none"}
            requirement = requirements[cerberus_rule]
            if (cerberus_rule in {"anyof", "oneof"} and constraint
                    and all(isinstance(rule, dict) and set(rule) == {"type"}
                            for rule in constraint)):
                types = [rule["type"] for rule in constraint]
                if cerberus_rule == "anyof":
                    return self._default_cerberus_translation(
                        field_name=field_name, cerberus_rule="type",
                        constraint=[item for group in types for item in
                                    (group if isinstance(group, (list, tuple)) else [group])],
                        found_value=found_value)
            return (f"The value for '{field_name}' must satisfy {requirement} of the configured alternatives.",
                    f"Check the alternatives: {constraint!r}.")

        if cerberus_rule == "unknown":
            return (f"The setting '{field_name}' is not recognized here.",
                    f"Remove '{field_name}' or correct its name if it is misspelled.",)

        if cerberus_rule == "schema":
            return (f"The '{field_name}' section contains an invalid setting.",
                    f"Check the settings under '{field_name}' and correct the value shown below.",)

        return (f"The value {found_value!r} for '{field_name}' is not valid.",
                f"Replace the value with one that satisfies the '{cerberus_rule}' rule."
                if cerberus_rule else f"Check the permitted values for '{field_name}'.",)

    @staticmethod
    def _format_constraint_values(
            constraint: Any, ) -> str:
        """Format one or more Cerberus constraint values."""
        if isinstance(constraint, (list, tuple, set)):
            values = [repr(value) for value in constraint]
        else:
            values = [repr(constraint)]

        if not values:
            return "(none)"

        if len(values) == 1:
            return values[0]

        if len(values) == 2:
            return f"{values[0]} and {values[1]}"

        return (", ".join(values[:-1]) + f", and {values[-1]}")

    @staticmethod
    def _format_user_details(error: Any) -> str:
        """Return only extra information that helps the user repair the YAML."""
        rule = error.rule or ""

        # For these errors the problem/suggestion already says everything useful.
        if rule in {"required", "unknown", "dependencies", "minlength", "maxlength", "nullable",
                    "min", "max", "type", "allowed", "regex", "forbidden"}:
            return ""

        value = error.value

        # Large nested mappings/lists are noise in a user-facing error. The
        # precise leaf location and suggestion are more useful.
        if isinstance(value, (dict, list, tuple, set)):
            return ""

        rendered = repr(value)
        if len(rendered) > 120:
            rendered = rendered[:117] + "..."

        return f"Current value: {rendered}"

    def _find_translation_rule(
            self, *, source: str, error_text: str, field_name: str | None = None,
            path: list[str] | None = None, cerberus_rule: str | None = None, ) -> dict[
                                                                                      str,
                                                                                      Any] | None:
        """Return the most specific matching translation rule."""
        candidates: list[tuple[int, dict[str, Any]]] = []
        full_path = ".".join(path or [])

        for rule in self.error_modifications:
            if rule.get("source") not in (None, source):
                continue

            trigger_phrase = rule.get("trigger_phrase")
            if trigger_phrase and trigger_phrase not in error_text:
                continue

            rule_field = rule.get("field_name")
            if rule_field and rule_field != field_name:
                continue

            rule_path = rule.get("path")
            if rule_path and rule_path != full_path:
                continue

            required_cerberus_rule = rule.get("cerberus_rule")
            if (required_cerberus_rule and required_cerberus_rule != cerberus_rule):
                continue

            specificity = 0
            specificity += 8 if rule_path else 0
            specificity += 4 if rule_field else 0
            specificity += 2 if required_cerberus_rule else 0
            specificity += 1 if trigger_phrase else 0
            specificity += int(rule.get("priority", 0))

            candidates.append((specificity, rule))

        if not candidates:
            return None

        candidates.sort(key=lambda candidate: candidate[0], reverse=True, )
        return candidates[0][1]

    def _describe_location(
            self, data: dict[str, Any], path: list[str], *, root_node: str | None,
            block_descriptor: str | None, ) -> str:
        """Describe where an error occurred in the configuration."""
        parts: list[str] = []
        current: Any = data
        for key in path:
            if isinstance(current, list) and key.isdigit():
                index = int(key)
                current = current[index] if index < len(current) else None
                label = f"[{index + 1}]"
                if isinstance(current, dict):
                    keys = tuple(dict.fromkeys(filter(None, (
                        block_descriptor, "name", "id", "type", "key"))))
                    descriptor = next((current[k] for k in keys if k in current), None)
                    if descriptor is not None:
                        label += f" {descriptor}"
                parts.append(label)
            else:
                current = current.get(key) if isinstance(current, dict) else None
                label = key
                if (root_node and block_descriptor and len(parts) == 1
                        and parts[0] == root_node and isinstance(current, dict)
                        and block_descriptor in current):
                    label += f" ({current[block_descriptor]})"
                parts.append(label)
        return " → ".join(parts) if parts else "the top level"

    @staticmethod
    def _describe_list_item(item: Any) -> str | None:
        """Return a concise description of a preceding list item."""
        if isinstance(item, dict):
            for descriptor_key in ("name", "id", "type", "key"):
                if descriptor_key in item:
                    return (f"the item with {descriptor_key} "
                            f"{item[descriptor_key]!r}")

            return "the preceding mapping"

        if isinstance(item, (str, int, float, bool)):
            return repr(item)

        return None

    @staticmethod
    def _get_value_from_path(
            data: Any, path: list[str], *, missing_value: Any = None, ) -> Any:
        """Return the value at a document path."""
        current = data

        for key in path:
            try:
                if isinstance(current, list) and key.isdigit():
                    current = current[int(key)]
                elif isinstance(current, dict):
                    if key not in current:
                        return missing_value
                    current = current[key]
                else:
                    return missing_value
            except (IndexError, TypeError):
                return missing_value

        return current

    @staticmethod
    def _describe_expected_type(
            technical_type: str, ) -> tuple[str, str]:
        """Translate a Cerberus type name into user-facing guidance."""
        type_map = {
            "string": ("text", "Enter text. Quote values when YAML may interpret them "
                               "as another type, such as 'yes' or '123'.",),
            "integer": ("an integer", "Use a whole number without decimals, such as 20 or -5.",),
            "float": ("a number", "Use a numeric value. Decimals are allowed, such as 20.7.",),
            "number": ("a number", "Use a numeric value. Decimals are allowed.",),
            "boolean": ("a true/false value", "Use true or false.",),
            "list": ("a list", "Place each list item on its own line beginning with '-'.",),
            "dict": ("a collection of key-value settings", "Use indented 'key: value' entries.",),
        }

        return type_map.get(technical_type, (f"a value of type '{technical_type}'",
                                             "Replace the value with the expected type.",), )

    def _format_human_readable_path(
            self, path: list[str], ) -> str:
        """Convert a validation path into readable location text."""
        return " → ".join(path) if path else "the top level"

    def _validate_error_rules(self) -> None:
        """Validate translation rule definitions."""
        seen_keys: set[str] = set()

        for rule in self.error_modifications:
            rule_key = rule.get("key")

            if not rule_key:
                raise ValueError("Every error translation rule must define a key.")

            if rule_key in seen_keys:
                raise ValueError(f"Duplicate error translation rule key: {rule_key}")

            seen_keys.add(rule_key)

            if "problem" not in rule or "suggestion" not in rule:
                raise ValueError(f"Error translation rule '{rule_key}' must define "
                                 "'problem' and 'suggestion'.")

    @staticmethod
    def _get_ordinal(number: int) -> str:
        """Return an ordinal representation such as ``1st`` or ``12th``."""
        if 11 <= number % 100 <= 13:
            suffix = "th"
        else:
            suffix = {
                1: "st", 2: "nd", 3: "rd",
            }.get(number % 10, "th")

        return f"{number}{suffix}"


ERROR_MODIFICATION_RULES: list[dict[str, Any]] = [{
    "key": "YAML_INDENTATION_ERROR", "source": "yaml",
    "trigger_phrase": "expected <block end>, but found '?'",
    "problem": "The YAML indentation is invalid.",
    "suggestion": ("Check that settings belonging to the same block are indented "
                   "to the same level."),
}, {
    "key": "YAML_QUOTED_SCALAR", "source": "yaml",
    "trigger_phrase": "while scanning a quoted scalar",
    "problem": "Quoted text is not terminated correctly.",
    "suggestion": ("Check for a missing closing quote or an invalid character "
                   "inside the quoted value."),
}, {
    "key": "YAML_UNEXPECTED_END", "source": "yaml", "trigger_phrase": "unexpected end of stream",
    "problem": "The file ended before the current YAML value was complete.",
    "suggestion": ("Check for a missing closing quote, bracket, brace, or value."),
}, {
    "key": "CONFIG_TYPE_MISMATCH", "source": "cerberus", "field_name": "config_type",
    "cerberus_rule": "allowed",
    "problem": ("The config_type value {found_value!r} does not identify the "
                "expected configuration format."),
    "suggestion": ("Confirm that the correct configuration file is being loaded "
                   "and use the required config_type value."),
}, {
    "key": "REQUIRED_FIELD", "source": "cerberus", "cerberus_rule": "required",
    "problem": "The required setting '{field_name}' is missing.",
    "suggestion": ("Add '{field_name}: <value>' to this section."),
}, {
    "key": "NULL_VALUE", "source": "cerberus", "cerberus_rule": "nullable",
    "problem": "The setting '{field_name}' cannot be empty.",
    "suggestion": "Provide a value for '{field_name}'.",
}, {
    "key": "UNKNOWN_FIELD", "source": "cerberus", "trigger_phrase": "unknown field",
    "problem": "The setting '{field_name}' is not allowed here.",
    "suggestion": ("Remove it or check the setting name for a spelling error."),
}, ]
