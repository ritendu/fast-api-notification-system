# app/logging.py
import logging
import structlog


def redact_recipient(recipient: str) -> str:
    if len(recipient) <= 4:
        return "*" * len(recipient)
    return "*" * (len(recipient) - 4) + recipient[-4:]


def configure_logging(env: str = "dev") -> None:
    renderer = (structlog.dev.ConsoleRenderer() if env == "dev"
                else structlog.processors.JSONRenderer())
    structlog.configure(
        processors=[
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            renderer,
        ],
        wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
    )


def get_logger(name: str = "notification"):
    return structlog.get_logger(name)
