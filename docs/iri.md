# The IRI service (`hependpoints.iri`)

A per-user service on localhost that speaks the [IRI Facility API](https://github.com/doe-iri/iri-facility-api-docs),
v1 at `/api/v1` and v2 at `/api/v2`, and runs the jobs through a hep-endpoints endpoint, so an IRI client runs a job here as it would at a DOE facility.
It is not a facility service of any site. Backends (`HEPEP_IRI_BACKEND`): `eaf` (the default), `local` (the
machine the service runs on), `grid` (the FNAL grid through jobsub) and `slurm` (a Slurm cluster reached by ssh), or
several in one service (`eaf,local,grid,slurm`): one facility with several compute resources, as
a client sees a DOE facility. The IRI code uses only the endpoint interface, so others can be added.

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
- `storage/locations/storage` describes the roots as the user's `project` space; `storage/access-endpoints` is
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
| `storage` | the directories in `HEPEP_IRI_ROOTS`: the service's working storage, whatever the backends |

Cores and memory asked for are recorded, not checked.

Jobs run one at a time in a named server of their own (`HEPEP_EAF_SERVER_NAME`, default `hepep`), next to the user's
own server, which is never touched; the EAF allows one named server besides the default one. The service starts the
server when a job needs it, and stops and removes it `HEPEP_EAF_LINGER_S` (default 120 s) after the last job. A job
that gets no server now (no free slice, the named-server place taken) waits as `queued` with the reason, is retried
each minute, and fails after `HEPEP_EAF_LAUNCH_WAIT_S` (default 1 h).

## Local resources

With the `local` backend the service offers `local-cpu`, jobs on the machine it runs on. The machine is shared with interactive users, so jobs run within a budget (`HEPEP_LOCAL_*`,
see `hependpoints.local`): by default two at a time, with two cores and half the machine's memory between them, at
`nice 10`, a day at most. Each job is pinned (`taskset`) to the cores it asks for (default 1) and learns their number
from `HEPEP_CORES`/`OMP_NUM_THREADS`; its memory share (default 2 GB) is its address-space limit. A job that does
not fit what is free waits as `queued`; one that exceeds the whole budget, or asks for a GPU, is refused. In agent
mode jobs run contained, with a `/proc` of their own.

## The grid

With the `grid` backend the service offers `grid`: one IRI job is one grid job (`hependpoints.jobsub`), under the
Analysis role. A grid is built for many jobs and this service is not yet trusted with many, so everything is capped
(`HEPEP_GRID_*`, see `hependpoints.iri.grid`): by default 5 unfinished jobs at once, 20 in 24 hours, 1 core and 4 GB
per job, 8 hours at most. `HEPEP_GRID_DRY_RUN=1` submits nothing and fails each job with the `jobsub_submit` line it
would have run; while the stop file (`<state>/grid/STOP`) exists nothing is submitted and the resource is `down`.

A worker does not see the service's files. The job's directory (required, at most 100 MB) is packed, put on dCache
scratch, unpacked on the worker, and its state at the end is unpacked over the original when the job has ended; every
path of the description must lie in it. So files appear when the job ends, not while it runs, and large data does not
belong in the directory: a job writes it to dCache itself, into the directory named by `$HEPEP_DATA_OUT` (its own,
under the endpoint's output directory, which is all its token may write to; it makes it before the first write, and
the job's status names it in `meta_data.data_out`). A job can read any file its token may read by streaming it
(XRootD, WebDAV) instead of copying it. An idle job is `queued`, with the queue's state in its status; the queue is
asked about a job once a minute.

### dCache scratch as storage

With `HEPEP_IRI_DCACHE_ROOT` the service has a second storage resource, `dcache-scratch`: where grid jobs put large
results. Storage is a filesystem, not a property of a backend: `storage` holds the working files of jobs that mount
it (the EAF, the local machine), `dcache-scratch` holds large data and is all a grid job reaches.

- Files there are written once and listings are costly, so it offers only `ls`, `stat`, `view`, `head`, `tail`,
  `file`, `checksum`, `download`, `mkdir`, `upload` (never over an existing file), `rm` and `mv`; the other calls
  answer 501. A listing of more than 1000 entries is refused.
- The filesystem calls carry small files (5 MB at most, by the specification). Large files are read and written
  directly: v2's `storage/access-endpoints/dcache-scratch` gives the XRootD address (`HEPEP_IRI_DCACHE_XROOTD`), to
  be used with the client's own grid token, and `storage/locations/dcache-scratch` describes it (`scratch`, dCache).
- Scratch is purged when unused: nothing is kept there.

The service never obtains credentials: the user's grid token must be valid in the shell that starts it (a vault
token lasts days; jobsub renews the short bearer tokens from it). There is no agent mode on the grid yet. The
production tools of an experiment (naming, declaring outputs, recovery of large campaigns) are a different thing and
stay where they are; this is for a job that an IRI client describes.

## A Slurm cluster

With the `slurm` backend the service offers one resource (its id is `HEPEP_SLURM_RESOURCE`) in front of a Slurm
cluster reached by ssh (`hependpoints.slurm_ssh`): one IRI job is one batch job. Settings and caps are
`HEPEP_SLURM_*` (see `hependpoints.iri.slurm`): by default 5 unfinished jobs at once, 20 in 24 hours, 4 cores and
8 GB per job, 8 hours at most, a dry run that shows the job file's header, and a stop file.

- ssh never prompts (`BatchMode`): the login must work with a key or a Kerberos ticket, extra options such as a
  gateway hop go in `HEPEP_SLURM_SSH_OPTIONS`, and the host keys must have been accepted once by hand.
  `HEPEP_SLURM_CHECK_COMMAND` (for example "is there a valid ticket") is checked at start and regularly; when it
  fails the resource is `down` and takes no new jobs.
- The work directory (`HEPEP_SLURM_WORKDIR`) must be on a filesystem all the cluster's nodes mount.
- The cluster does not see the service's files: the job's directory (at most 100 MB) is carried to it and back over
  the ssh connection, as on the grid but with no token involved, and files appear when the job has ended.
- There is no agent mode: on a cluster with shared accounts a job is not separated even from other people's.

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

Every call except the status group needs the bearer token. It is a secret of the service's own: the content of
`HEPEP_IRI_TOKEN_FILE` (default `<state root>/iri/token`, mode 600), written at the first start and named in the
service's first line; in agent mode the agent token. Localhost on a shared machine is open to all its users; the
token is what keeps them out. The EAF hub token is used by the service for its own hub calls and is never a client's
token.

This is a stand-in (`hependpoints/iri/auth.py`): a facility's IRI service accepts tokens the facility issues and
checks against its identity system, and learns from them who the caller is. Fermilab issues no such token for this
per-user prototype; when it does, that module is the one to replace.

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
| `HEPEP_IRI_BACKEND` | `eaf` (default), `local`, `grid`, `slurm`, or several: `eaf,local,grid,slurm` |
| `HEPEP_IRI_HOST`, `HEPEP_IRI_PORT` | where to listen (default `127.0.0.1`, `8460`) |
| `HEPEP_IRI_TOKEN_FILE` | the service's bearer token (default `<state root>/iri/token`, written at the first start) |
| `HEPEP_IRI_DCACHE_ROOT`, `HEPEP_IRI_DCACHE_XROOTD` | a dCache directory as the second storage resource `dcache-scratch`, and its XRootD address |
| `HEPEP_IRI_ROOTS` | directories the filesystem calls may touch, `:`-separated; must be mounted at the same path in the EAF servers |
| `HEPEP_IRI_PROJECT` | the project `account/projects` reports |
| `HEPEP_IRI_FACILITY_NAME`, `HEPEP_IRI_ORGANIZATION` | what `facility` reports |
| `HEPEP_IRI_POLL_S` | how often unfinished jobs are checked (default 10 s) |
| `HEPEP_IRI_ACCESS_LOG` | `1`: log every HTTP request too (default: jobs and server actions only) |
| `HEPEP_EAF_*` | the EAF endpoint (README) |

State: `<HEPEP_STATE_DIR>/iri/jobs` (job table) and `<HEPEP_STATE_DIR>/iri/eaf` (endpoint records).

## Agent mode

A job runs as the user and sees what the user can: on the EAF that is the experiment storage every server mounts, the user's EAF
home (`.ssh`, credentials of other tools) and their interactive home over NFS. Whoever holds the token can therefore
read and change all of it through a job script. For an AI agent, or any client that should not have that reach,
start the service in agent mode:

```bash
hepep-iri prepare          # once: workspace, agent token, image, Spack cache
hepep-iri --agent          # listens on port 8461 (HEPEP_IRI_AGENT_PORT)
```

In agent mode

- every job runs in an Apptainer container (`--containall`) that sees the agent workspace
  (`HEPEP_IRI_AGENT_WORKSPACE`, read-write), `/cvmfs` and the Spack cache (read-only), and nothing else: no home
  directory, no other storage, no variables of the service; the job's directory and every path in its description
  must lie in the workspace, and output not sent elsewhere goes to `stdout.txt`/`stderr.txt` in its directory;
- the filesystem calls serve the workspace only;
- the bearer token is the agent token (`HEPEP_IRI_AGENT_TOKEN_FILE`, made by `prepare`), never the EAF hub token,
  which stays with the service;
- a job may name the configured image in `container` (or leave it out); other images and volume mounts are refused;
- GPU jobs get `--nv`; inside an EAF server that cannot be combined with `--containall`, so a GPU job gets the
  server's own `/dev`, `/proc/driver/nvidia` and `/proc/devices` (read-only) and the server's `NVIDIA_VISIBLE_DEVICES`,
  which the driver needs to find the MIG slice, and still nothing else of `/proc`, no home and no other storage;
- the job learns the server's core count from `HEPEP_CORES` and `OMP_NUM_THREADS` (without `/proc`, `nproc` inside
  sees the whole machine).

The container starts without `/proc`: an EAF server refuses to mount a new one, and binding the server's own would
show the environments of the user's other processes, which hold tokens. Python, the experiment setup and its
executables were checked to run without it.

What agent mode does not do: it does not block the network (unprivileged Apptainer cannot), so a job can send out what
it can see, which is the workspace. Keep the agent token in the harness that makes the IRI calls, outside the agent's
reach (not as a variable inside the agent's own sandbox). The normal service and the agent service share the user's
one named server; run one of them at a time.

| Variable | Meaning |
|---|---|
| `HEPEP_IRI_AGENT_WORKSPACE` | the one directory agent jobs and the filesystem calls use (required) |
| `HEPEP_IRI_AGENT_TOKEN_FILE` | the agent token (default `<state root>/iri-agent/token`) |
| `HEPEP_CONTAIN_IMAGE` | the image, an unpacked directory (the EAF cannot mount SIF files) |
| `HEPEP_CONTAIN_IMAGE_SOURCE` | what `prepare` builds the image from, e.g. `docker://...` |
| `HEPEP_CONTAIN_APPTAINER` | apptainer (default: OSG's build on `/cvmfs`) |
| `HEPEP_CONTAIN_RO` | read-only binds, `:`-separated (default `/cvmfs`) |
| `HEPEP_CONTAIN_SPACK_CACHE`, `HEPEP_CONTAIN_SPACK_WARMUP` | a Spack cache bound read-only, and the shell line `prepare` fills it with (a fresh Spack home costs minutes on the EAF) |

## Limits

- One job at a time; no containers, no multi-node jobs.
- No capacity check: the hub API does not say which slices are free, so a full size shows only as a slow start.
- Finished filesystem tasks are kept in memory only.

`tests/test_iri.py` runs the service against a fake hub, offline.
