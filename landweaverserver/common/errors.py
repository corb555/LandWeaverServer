"""Shared exceptions used across LandWeaver subsystems.

These exceptions describe the scope of a failure without prescribing pipeline
lifecycle policy. Rendering code may raise ``JobError`` when the current job
cannot produce a correct result, while pipeline orchestration decides how that
error affects job state.
"""


class JobError(Exception):
    """Raised when the current job cannot complete correctly.

    A ``JobError`` represents an expected, job-scoped failure such as invalid
    configuration, missing required parameters, unusable input resources, or
    other conditions that make the current render invalid without implying that
    the daemon itself is unhealthy.

    Pipeline orchestration should treat this as a job cancellation condition.
    Unexpected exceptions should remain distinct so they can be handled as
    programming or infrastructure failures.
    """
