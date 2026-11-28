"""An IRI Facility API (v1 at /api/v1, v2 at /api/v2) in front of hep-endpoints: a small per-user service that lets an IRI client run jobs on
an endpoint the way it runs them at a DOE facility (same calls, another address).

The service runs as the user, on the machine where the user works, and listens on localhost by default. It speaks
the part of the IRI Facility API v1 that a job needs:

    status      facility, facility/sites, status/resources, compute/resources,
                filesystem/resources, status/incidents, status/events                  (open, as in the spec)
    account     account/projects (one project), account/capabilities (none)
    compute     compute/job, compute/status, compute/cancel                             (the endpoint)
    filesystem  ls, view, head, tail, stat, file, checksum, download, mkdir, upload,
                cp, mv, rm, symlink, compress, extract (not chmod, chown)            (files as the user)
    task        task, task/{id} (GET, DELETE)                                           (filesystem results)

Behind it are one or more backends (``HEPEP_IRI_BACKEND``: ``eaf``, ``local``), each supplying compute resources
with their endpoint; together they are one facility (hependpoints.iri.facility), with the service's storage roots
and its check of the bearer token (hependpoints.iri.auth). The IRI code itself uses only the endpoint interface
(submit / status / cancel, JobStatus.queued and exit_code, and tick() where the endpoint has it).

Settings (environment, or a preset, see hependpoints.site):

  HEPEP_IRI_BACKEND        the backend: eaf (default), local, grid, or several as one facility: eaf,local,grid
  HEPEP_IRI_TOKEN_FILE     the service's bearer token (default <state root>/iri/token; see hependpoints.iri.auth)
  HEPEP_IRI_HOST, _PORT    where to listen (default 127.0.0.1, 8460)
  HEPEP_IRI_ROOTS          directories the filesystem calls may touch, ':'-separated (default: the backend's)
  HEPEP_IRI_PROJECT        the one project account/projects reports (default "default")
  HEPEP_IRI_FACILITY_NAME  the facility name reported (default: a neutral description of this service)
  HEPEP_IRI_ORGANIZATION   the organization reported (default empty)
  HEPEP_IRI_POLL_S         how often unfinished jobs are checked (default 10)
  HEPEP_IRI_ACCESS_LOG     1: also log every HTTP request (default off: the log shows jobs and server actions)
  HEPEP_IRI_AGENT_*, HEPEP_CONTAIN_*   agent mode (hepep-iri --agent): contained jobs, a workspace, its own token;
                           see hependpoints.iri.agent and docs/iri.md

The job table lives in <HEPEP_STATE_DIR>/iri. Run it with ``python -m hependpoints.iri`` or ``hepep-iri`` (needs the
extra ``iri``: fastapi, uvicorn, python-multipart). See docs/iri.md.
"""

PREFIX = "/api/v1"
VERSIONS = ("v1", "v2")                 # each served at /api/<version>
