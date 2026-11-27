# The IRI service (`hependpoints.iri`)

A per-user service on localhost that speaks the [IRI Facility API](https://github.com/doe-iri/iri-facility-api-docs),
v1 at `/api/v1` and v2 at `/api/v2`, and runs the jobs through a hep-endpoints endpoint, so an IRI client runs a job here as it would at a DOE facility.
It is not a facility service of any site. The one backend today is the EAF; the IRI code uses only the endpoint
interface, so others can be added.

## Calls

| Group | Calls | Behind it |
|---|---|---|
| status | `facility`, `facility/sites`, `status/resources`, `compute/resources`, `filesystem/resources` | fixed answers, one site; compute is "up" when the site answers |
| | `status/incidents`, `status/events` | always empty: the state is in each resource's `current_status` |
| account | `account/projects`, `account/capabilities` | one project (`HEPEP_IRI_PROJECT`); no allocations or capabilities |
| compute | `compute/job`, `compute/status`, `compute/cancel` | the endpoint |
| filesystem | `ls`, `view`, `head`, `tail`, `stat`, `file`, `checksum`, `download`, `mkdir`, `upload`, `cp`, `mv`, `rm`, `symlink`, `compress`, `extract` | files as the user, inside `HEPEP_IRI_ROOTS`; answered as tasks |
| task | `task`, `task/{id}` (GET, DELETE) | results of the filesystem calls |

Other calls of the specification answer 501: changing a submitted job, `chmod`, `chown`. Every error is a problem
document (`application/problem+json`).

Every call except the status group needs the token (see Login). Nothing leaves the roots: a path is checked after
following its links, and `cp`/`compress` with `dereference` refuse links that lead out; `extract` refuses members
that would land outside the target. `rm` removes a file, a link (never what it points to) or a whole directory, never
a root itself; each removal is in the service log. `download` gives a text file of at most 5 MB; as at NERSC, a binary file
cannot be downloaded (the task fails). Interactive documentation: `/api/v1/docs`, `/api/v2/docs`.

### v2

v2 follows the 2.0.0 that NERSC serves (`api.iri.nersc.gov/api/v2/openapi.json`; the doe-iri repository has no
v2 specification yet). It is the same service, sharing jobs and tasks, with these differences from v1:

- the file reads `ls`, `view`, `head`, `tail`, `stat`, `file`, `checksum`, `download` and `rm`, and the listing
  `filesystem/resources`, are POST with the arguments in a JSON body; the v1 forms answer 405;
- `account/whoami` gives the user name;
- `storage/locations/eaf-storage` describes the roots as the user's `project` space; `storage/access-endpoints` is
  empty (no Globus, XRootD or S3 endpoint);
- resource types and compressions are URNs (`urn:doe-iri:resource:compute`, `urn:doe-iri:compression:gzip`);
- facility, sites and resources carry `_links` to themselves.

`tests/test_iri_clients.py` runs the doe-iri clients against the service: `amsc-iri` (v1) and `amsc-iri-v2`, whose
strict models read every answer, and the AmSC toolkit (`amscrot`), which runs a job through discovery, plan, submit,
wait and output fetch. They are not dependencies; the test is skipped where they are not installed.

## EAF resources

| Resource | What a job gets |
|---|---|
| `eaf-cpu` | a CPU server (`HEPEP_EAF_CPU_PROFILE`, `HEPEP_EAF_CPU_IMAGE`), 8 cores when tested |
| `eaf-gpu` | a GPU slice, tried in the order of `HEPEP_EAF_SLICES`; 2 CPU cores |
| `eaf-gpu-10gb`, `-20gb`, `-40gb` | exactly that slice; 2 CPU cores |
| `eaf-storage` | the directories in `HEPEP_IRI_ROOTS` |

Cores and memory asked for are recorded, not checked.

Jobs run one at a time in a named server of their own (`HEPEP_EAF_SERVER_NAME`, default `hepep`), next to the user's
own server, which is never touched; the EAF allows one named server besides the default one. The service starts the
server when a job needs it, and stops and removes it `HEPEP_EAF_LINGER_S` (default 120 s) after the last job. A job
that gets no server now (no free slice, the named-server place taken) waits as `queued` with the reason, is retried
each minute, and fails after `HEPEP_EAF_LAUNCH_WAIT_S` (default 1 h).

## From a job description to a command

An IRI job names an executable and its arguments; a client that wants a script uploads it and runs `/bin/bash
script.sh`. The service runs, detached in the server:

```bash
cd <directory> || exit 1
export NAME='value'                      # each entry of environment
source <pre_launch>                      # if given
<executable> <arguments...> < <stdin_path> > <stdout_path> 2> <stderr_path>
rc=$?
source <post_launch>                     # if given
exit $rc
```

States: `new`, `queued`, `active`, `completed`, `failed` (with `exit_code`), `canceled`. A job still running after
`attributes.duration` seconds is killed and `failed` ("timed out"). The job's log is in `<HEPEP_EAF_WORKDIR>/<job id>/`
(path in the status's `meta_data`). Refused at once: containers, reservations, more than one node, launchers other than
`single`, a GPU on `eaf-cpu`, relative paths, a directory that does not exist.

## Login

Every call except the status group needs the user's EAF hub token as bearer token, the content of
`HEPEP_EAF_TOKEN_FILE` (mode 600). Localhost on a shared machine is open to all its users; the token is what keeps
them out.

## Run it

```bash
python -m pip install -e '.[iri]'
export HEPEP_PRESET=<your preset>        # or the HEPEP_* variables one by one
nohup hepep-iri </dev/null >> /path/to/your/data/area/hepep-iri.log 2>&1 &
```

Stop it with `pkill -u "$USER" -f hepep-iri`; `tmux` works as well. `nohup` keeps it running after logout; jobs
survive a restart (they are picked up from the job table). No Kerberos ticket is needed. Try it with the example
client, the token in `IRI_TOKEN`:

```bash
python3 examples/iri_hello_job.py <a directory under the storage roots> eaf-cpu
```

## Settings

Environment variables or lines of a preset (`HEPEP_PRESET`, see the README):

| Variable | Meaning |
|---|---|
| `HEPEP_IRI_HOST`, `HEPEP_IRI_PORT` | where to listen (default `127.0.0.1`, `8460`) |
| `HEPEP_IRI_ROOTS` | directories the filesystem calls may touch, `:`-separated; must be mounted at the same path in the EAF servers |
| `HEPEP_IRI_PROJECT` | the project `account/projects` reports |
| `HEPEP_IRI_FACILITY_NAME`, `HEPEP_IRI_ORGANIZATION` | what `facility` reports |
| `HEPEP_IRI_POLL_S` | how often unfinished jobs are checked (default 10 s) |
| `HEPEP_IRI_ACCESS_LOG` | `1`: log every HTTP request too (default: jobs and server actions only) |
| `HEPEP_EAF_*` | the EAF endpoint (README) |

State: `<HEPEP_STATE_DIR>/iri/jobs` (job table) and `<HEPEP_STATE_DIR>/iri/eaf` (endpoint records).

## Limits

- One job at a time; no containers, no multi-node jobs.
- No capacity check: the hub API does not say which slices are free, so a full size shows only as a slow start.
- Finished filesystem tasks are kept in memory only.

`tests/test_iri.py` runs the service against a fake hub, offline.
