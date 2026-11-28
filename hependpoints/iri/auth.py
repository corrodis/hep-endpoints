"""Who may use the service: the check of the bearer token.

THIS IS A STAND-IN. A facility's IRI service accepts tokens that the facility issues and can check against its own
identity system (at NERSC an OIDC client credential; on the AmSC platform a Globus token), and it learns from the
token who the caller is and what they may do. Fermilab issues no such token for this service: it is a per-user
prototype. Until it does, the service has a secret of its own:

  normal mode   HEPEP_IRI_TOKEN_FILE (default <state root>/iri/token): a random token written at the first start,
                mode 0600. Whoever can read it is the user.
  agent mode    HEPEP_IRI_AGENT_TOKEN_FILE, made by ``hepep-iri prepare``: a second secret, for clients that should
                only get contained jobs in the agent workspace.

The EAF hub token is not accepted and never has to leave the service, which uses it for its own hub calls.

When Fermilab can issue and check tokens for this purpose, this module is the one to replace: ``for_service`` returns
the check the whole service uses, and a real one would also return who the caller is, so that jobs run under that
identity and a token can carry less than all of a user's rights (the question agent mode answers by other means).
"""
from __future__ import annotations

import hmac
import os
import secrets
from pathlib import Path
from typing import Callable, Tuple

from .config import Settings
from .resources import Unavailable


def file_token(token_file: Path, create: bool = False) -> Callable[[str], bool]:
    """A check against the one token in `token_file`, which must be readable by the user only. With `create`, a
    random token is written there first if there is none."""
    if create and not token_file.exists():
        token_file.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(token_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w") as fh:
            fh.write(secrets.token_urlsafe(32) + "\n")

    def check(token: str) -> bool:
        try:
            if os.stat(token_file).st_mode & 0o077:
                raise Unavailable(f"{token_file} is readable by others; chmod 600 it")
            real = token_file.read_text().strip()
        except OSError as e:
            raise Unavailable(f"the token file {token_file}: {e.strerror}") from None
        return bool(real) and hmac.compare_digest(token.encode(), real.encode())
    return check


def for_service(cfg: Settings) -> Tuple[Callable[[str], bool], str]:
    """(the token check, a hint for a client that sent the wrong token) for this service's mode."""
    if cfg.agent:
        return file_token(cfg.agent_token_file), ("Send the agent token (the one in HEPEP_IRI_AGENT_TOKEN_FILE) as "
                                                  "the bearer token.")
    return file_token(cfg.token_file, create=True), f"Send the token in {cfg.token_file} as the bearer token."
