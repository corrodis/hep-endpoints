# The IRI service (`hependpoints.iri`)

A small service that each user runs for themself, on the machine where they work, listening on localhost. It
speaks the [IRI Facility API v1](https://github.com/doe-iri/iri-facility-api-docs) on one side and drives a
hep-endpoints endpoint on the other, so that an IRI client (a workflow tool, the `doe-iri` client) runs a job here the
way it runs one at a DOE facility: same calls, another address. It is not a facility service of any site.

Today the one backend is the EAF (`hependpoints.eaf`); the IRI code itself uses only the endpoint interface, so
other backends (the grid, Slurm) can be added beside it.

## What it offers

| Group | Calls | Behind it |
|---|---|---|
| status | `facility`, `status/resources`, `compute/resources`, `filesystem/resources` | fixed answers; compute is "up" when the site answers |
| account | `account/projects` | one project (`HEPEP_IRI_PROJECT`) |
| compute | `compute/job`, `compute/status`, `compute/cancel` | the endpoint |
| filesystem | `ls`, `view`, `head`, `tail`, `stat`, `mkdir`, `upload` | file operations as the user, inside the storage roots |
| task | `task`, `task/{id}` | the results of the filesystem calls |

Other calls of the specification answer 501. Interactive documentation is at `/api/v1/docs`.

EAF resources:

| Resource | What a job gets |
|---|---|
| `eaf-cpu` | a CPU server (`HEPEP_EAF_CPU_PROFILE`, `HEPEP_EAF_CPU_IMAGE`); 8 cores when tested |
| `eaf-gpu` | a GPU slice, tried in the order of `HEPEP_EAF_SLICES`; the server had 2 CPU cores when tested |
| `eaf-gpu-10gb`, `eaf-gpu-20gb`, `eaf-gpu-40gb` | exactly that slice (2 CPU cores) |

A job that needs many CPU cores belongs on `eaf-cpu`. The cores and memory a job description asks for are recorded
but not checked against what the server has.
| `eaf-storage` | the directories in `HEPEP_IRI_ROOTS` (default: the EAF job directory) |

## How a job runs

1. The client creates a directory and uploads its files (`filesystem/mkdir`, `filesystem/upload`).
2. It submits a job description (`compute/job/<resource>`): executable, arguments, directory, environment, output
   paths, duration. The call answers at once with a job id.
3. The service's job loop hands the job to the endpoint, which starts a server if none runs and starts the job in it,
   detached. One job runs at a time on the user's one server; others are `queued`.
4. The client asks for the state (`compute/status`) and reads the results (`filesystem/view`).
5. When no job is left, the loop stops the server the endpoint started, `HEPEP_EAF_LINGER_S` (default 120 s) after
   the last job, and removes it.

Jobs run in a named server of their own, `hepep` (`HEPEP_EAF_SERVER_NAME`), next to the server the user works in,
which is never touched. The hub must allow named servers, and the user needs a free named-server place (the EAF
allows one besides the default server). With `HEPEP_EAF_SERVER_NAME=-` the jobs use the default server instead; a
server the user started there by hand is used when it fits and never stopped.

IRI states: `new`, `queued`, `active`, `completed`, `failed` (with `exit_code`), `canceled`.

## From a job description to a command

An IRI job names an executable and its arguments, not a script; a client that wants a script uploads it and runs it
with `/bin/bash`. The service turns the description into a few lines of shell, run detached in the server:

```bash
cd <directory> || exit 1
export NAME='value'                      # each entry of environment
source <pre_launch>                      # if given
<executable> <arguments...> < <stdin_path> > <stdout_path> 2> <stderr_path>
rc=$?
source <post_launch>                     # if given
exit $rc
```

`attributes.duration` (seconds) is the wall time: a job still running then is killed and reported `failed` ("timed
out"). The job's own log (`job.log`) and its exit record are in `<HEPEP_EAF_WORKDIR>/<job id>/`; the status lists the
log's path in `meta_data`.

What is refused at once, with the reason: containers, reservations, more than one node, launchers other than
`single`, a GPU on `eaf-cpu`, relative paths, a working directory that does not exist.

A job whose server cannot be had now (no free slice, the named-server place taken, a server started by hand in the
way) waits as `queued`, with the reason in its message, and is retried each minute; after an hour
(`HEPEP_EAF_LAUNCH_WAIT_S`) it fails with that reason.

## Login

The bearer token of every request that reads or changes anything must be the user's EAF hub token, the one in
`HEPEP_EAF_TOKEN_FILE` (mode 600) that the endpoint uses for its own hub calls. Localhost on a shared machine is open
to every user of that machine, so only the status calls are open, as in the specification.

## Settings

All settings are environment variables or lines of a preset (`HEPEP_PRESET`, see the README):

| Variable | Meaning |
|---|---|
| `HEPEP_IRI_HOST`, `HEPEP_IRI_PORT` | where to listen (default `127.0.0.1`, `8460`) |
| `HEPEP_IRI_ROOTS` | directories the filesystem calls may touch, `:`-separated; must be on storage the EAF servers mount |
| `HEPEP_IRI_PROJECT` | the project reported by `account/projects` |
| `HEPEP_IRI_FACILITY_NAME`, `HEPEP_IRI_ORGANIZATION` | what `facility` reports |
| `HEPEP_IRI_POLL_S` | how often unfinished jobs are checked (default 10 s) |
| `HEPEP_EAF_*` | the EAF endpoint: job directory, shared prefix, token file, images, slices (README) |

The job table is kept in `<HEPEP_STATE_DIR>/iri/jobs`, the EAF endpoint's records in `<HEPEP_STATE_DIR>/iri/eaf`.

## Run it

```bash
python -m pip install -e '.[iri]'
export HEPEP_PRESET=<your preset>        # or the HEPEP_* variables one by one
hepep-iri                                # or: python -m hependpoints.iri
```

Then, with the token in `IRI_TOKEN`:

```bash
python3 examples/iri_hello_job.py <a directory under the storage roots> eaf-cpu
```

## Keeping it running

The service runs as long as the process does. On a shared interactive machine, start it so that it survives the end
of the login and writes to a log file in a data area (not the home directory), for example with `nohup`:

```bash
L=/path/to/your/data/area/hepep-iri.log
nohup hepep-iri </dev/null >> "$L" 2>&1 &
```

and stop it with `pkill -u "$USER" -f hepep-iri`. A `tmux` session works as well and lets you watch it. After a
restart (or a reboot of the machine) jobs that were running are picked up again from the job table. The service needs
no Kerberos ticket: it reads the token file and its own directories only. The log shows each job's states and each
server start, stop and replacement; `HEPEP_IRI_ACCESS_LOG=1` adds every HTTP request.

## Tests

`tests/test_iri.py` runs the service against a fake hub and runs the job's command in a local shell: no EAF, no
network. They are skipped when the `iri` extra is not installed.

## Limits

- One job at a time on the user's one server; no containers, no multi-node jobs.
- The job's files must be on storage that the EAF servers mount at the same path.
- Finished filesystem tasks are kept in memory only.
- A queued job whose launch fails (no free slice) is retried on every pass of the loop, each try waiting up to the
  slice timeout.
