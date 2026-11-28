"""The HTTP face: the part of the IRI Facility API v1 that a job needs, under /api/v1.

Filesystem calls answer with a task id, as the specification says; here the work is already done when the call
returns, so the first GET of the task has the result. Calls of the specification that are missing answer 501, which
is how IRI clients learn what a facility offers; every error is a problem document (RFC 9457). Every call that reads or changes anything needs the bearer token
(localhost on a shared machine is open to every user of that machine); only the status calls are open.
"""
from __future__ import annotations

import datetime as dt
import logging
import os
import threading
import uuid
from collections import OrderedDict
from typing import Callable, Optional

from fastapi import Body, Depends, FastAPI, File, Query, Request, UploadFile
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from starlette.exceptions import HTTPException as StarletteHTTPException

from .. import __version__
from . import VERSIONS
from .config import Settings
from .fs import MAX_BYTES as MAX_VIEW, Files, Refused, WriteOnceFiles
from .jobs import JobStore, SpecError
from .resources import Facility, Unavailable

MAX_TASKS = 2000
log = logging.getLogger("hependpoints.iri")


class Problem(Exception):
    def __init__(self, status: int, title: str, detail: str = ""):
        self.status, self.title, self.detail = status, title, detail


def create_app(cfg: Settings, store: JobStore, backend: Facility) -> FastAPI:
    root = FastAPI(title=cfg.facility_name, version=__version__, docs_url=None, openapi_url=None, redoc_url=None)
    stores = {st.id: (st, (WriteOnceFiles if st.write_once else Files)(st.roots)) for st in backend.storages}
    compute_ids = [r.id for r in backend.compute]
    started = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    tasks: "OrderedDict[str, dict]" = OrderedDict()
    tasks_lock = threading.Lock()

    def problem_response(request: Request, status: int, title: str, detail: str) -> JSONResponse:
        return JSONResponse(status_code=status, media_type="application/problem+json",
                            content={"type": "about:blank", "status": status, "title": title,
                                     "detail": detail, "instance": str(request.url)})

    def handle_errors(app: FastAPI) -> None:
        @app.exception_handler(Problem)
        async def problem(request: Request, exc: Problem):
            return problem_response(request, exc.status, exc.title, exc.detail)

        @app.exception_handler(StarletteHTTPException)          # unknown paths (404), wrong methods (405)
        async def http_problem(request: Request, exc: StarletteHTTPException):
            titles = {404: "Not Found", 405: "Method Not Allowed"}
            return problem_response(request, exc.status_code, titles.get(exc.status_code, "Error"), str(exc.detail))

        @app.exception_handler(RequestValidationError)          # a request that does not match the schema
        async def invalid(request: Request, exc: RequestValidationError):
            detail = "; ".join(f"{'.'.join(map(str, e.get('loc', ())))}: {e.get('msg', '')}" for e in exc.errors())
            return problem_response(request, 422, "Unprocessable Entity", detail)


    handle_errors(root)

    def user(request: Request) -> None:
        scheme, _, token = request.headers.get("authorization", "").partition(" ")
        token = token.strip() if scheme.lower() == "bearer" else ""
        try:
            ok = bool(token) and backend.check_token(token)
        except Unavailable as e:
            raise Problem(503, "Service Unavailable", str(e)) from None
        if not ok:
            raise Problem(401, "Unauthorized", ("no bearer token" if not token else "the bearer token is not the "
                                                "user's") + ". " + backend.token_hint)

    auth = [Depends(user)]

    def version_app(version: str) -> FastAPI:
        """The calls of one version of the API, mounted at /api/<version>; v2 differs from v1 in the filesystem
        reads (POST with a body), account/whoami, storage/*, and _links on the status objects."""
        app = FastAPI(title=f"{cfg.facility_name} (IRI {version})", version=__version__, docs_url="/docs",
                      openapi_url="/openapi.json", redoc_url=None)
        handle_errors(app)
        PREFIX = ""                         # noqa: N806 -- the routes below are relative to the mount
        v2 = version == "v2"

        # -- facility, resources, projects ---------------------------------------------------------------------------
        def base(request: Request) -> str:
            return f"{request.url.scheme}://{request.url.netloc}/api/{version}"

        def kind_of(word: str) -> str:
            """v1 names a resource type with a word (compute), v2 with a URN (urn:doe-iri:resource:compute)."""
            return f"urn:doe-iri:resource:{word}" if v2 else word

        def compression(body: dict) -> str:
            """v1 names it (gzip), v2 with a URN (urn:doe-iri:compression:gzip); either is taken."""
            return (body.get("compression") or "gzip").rsplit(":", 1)[-1]

        def linked(obj: dict) -> dict:
            """v2 objects carry HAL links (_links), at least to themselves."""
            if v2:
                obj["_links"] = {"self": {"href": obj["self_uri"]}}
            return obj

        def resources(request: Request) -> list:
            b = base(request)
            def up(r) -> str:
                try:
                    return "unknown" if r.alive is None else ("up" if r.alive() else "down")
                except Exception:  # noqa: BLE001 -- a status page must not fail
                    return "unknown"
            rows = [(r.id, "compute", r.description, up(r), "compute", r.group) for r in backend.compute]
            for st, fs in stores.values():
                rows.append((st.id, "storage", st.description + ": " + ", ".join(map(str, fs.roots)),
                             "up" if all(p.is_dir() for p in fs.roots) else "down", "filesystem", st.group))
            return [linked({"id": rid, "name": rid, "description": desc, "last_modified": started, "group": group,
                            "current_status": status, "resource_type": kind_of(rtype),
                            "supported_endpoints": [endpoint],
                            "self_uri": f"{b}/status/resources/{rid}", "site_uri": f"{b}/facility/sites/local",
                            "capability_uris": []}) for rid, rtype, desc, status, endpoint, group in rows]

        @app.get(f"{PREFIX}/facility")
        def facility(request: Request):
            b = base(request)
            return linked({"id": "hepep-iri", "name": cfg.facility_name, "short_name": "hepep-iri",
                    "description": "An IRI Facility API that the user runs for themself in front of hep-endpoints. Not "
                                   "a service of the site." + (" Agent mode: every job runs in a container that sees "
                                   "only the agent workspace and read-only software." if cfg.agent else ""),
                    "organization_name": cfg.organization, "last_modified": started,
                    "self_uri": f"{b}/facility", "site_uris": [f"{b}/facility/sites/local"]})

        def site(request: Request) -> dict:
            b = base(request)
            return linked({"id": "local", "name": cfg.facility_name, "short_name": "local",
                    "description": "Where this service runs its jobs", "last_modified": started,
                    "operating_organization": cfg.organization, "self_uri": f"{b}/facility/sites/local",
                    "resource_uris": [r["self_uri"] for r in resources(request)]})

        @app.get(f"{PREFIX}/facility/sites")
        def sites(request: Request, name: Optional[str] = None, short_name: Optional[str] = None):
            s = site(request)
            return [s] if name in (None, s["name"]) and short_name in (None, s["short_name"]) else []

        @app.get(f"{PREFIX}/facility/sites/{{site_id}}")
        def one_site(request: Request, site_id: str):
            if site_id != "local":
                raise Problem(404, "Not Found", f"no site {site_id!r}; the one site is 'local'")
            return site(request)

        # No incidents or events are recorded: the state of the site is in each resource's current_status.
        @app.get(f"{PREFIX}/status/incidents")
        def incidents():
            return []

        @app.get(f"{PREFIX}/status/incidents/{{incident_id}}")
        def one_incident(incident_id: str):
            raise Problem(404, "Not Found", f"no incident {incident_id!r}; this service records none")

        @app.get(f"{PREFIX}/status/events")
        def events():
            return []

        @app.get(f"{PREFIX}/status/events/{{event_id}}")
        def one_event(event_id: str):
            raise Problem(404, "Not Found", f"no event {event_id!r}; this service records none")

        @app.get(f"{PREFIX}/status/resources")
        def status_resources(request: Request, name: Optional[str] = None, resource_type: Optional[str] = None):
            return [r for r in resources(request)
                    if (name is None or r["name"] == name)
                    and (resource_type is None or resource_type in (r["resource_type"], r["resource_type"].rsplit(":", 1)[-1]))]

        @app.get(f"{PREFIX}/status/resources/{{resource_id}}")
        def status_resource(request: Request, resource_id: str):
            for r in resources(request):
                if r["id"] == resource_id:
                    return r
            raise Problem(404, "Not Found", f"no resource {resource_id!r}")

        @app.get(f"{PREFIX}/compute/resources")
        def compute_resources(request: Request):
            return [r for r in resources(request) if r["resource_type"] == kind_of("compute")]

        @app.api_route(f"{PREFIX}/filesystem/resources", methods=["POST" if v2 else "GET"])
        def filesystem_resources(request: Request):
            return [r for r in resources(request) if r["resource_type"] == kind_of("storage")]

        def project(request: Request) -> dict:
            return {"id": cfg.project, "name": cfg.project, "description": f"The {cfg.project} project",
                    "user_ids": [cfg.user], "last_modified": started,
                    "self_uri": f"{base(request)}/account/projects/{cfg.project}"}

        # Capabilities are what allocations are given in; there is no accounting by allocation here.
        @app.get(f"{PREFIX}/account/capabilities")
        def capabilities():
            return []

        @app.get(f"{PREFIX}/account/capabilities/{{capability_id}}")
        def one_capability(capability_id: str):
            raise Problem(404, "Not Found", f"no capability {capability_id!r}; this service has none")

        @app.get(f"{PREFIX}/account/projects", dependencies=auth)
        def projects(request: Request):
            return [project(request)]

        @app.get(f"{PREFIX}/account/projects/{{project_id}}", dependencies=auth)
        def one_project(request: Request, project_id: str):
            if project_id != cfg.project:
                raise Problem(404, "Not Found", f"no project {project_id!r}")
            return project(request)

        @app.get(f"{PREFIX}/account/projects/{{project_id}}/project_allocations", dependencies=auth)
        def allocations(project_id: str):
            return []                           # no accounting by allocation

        @app.get(f"{PREFIX}/account/projects/{{project_id}}/project_allocations/{{allocation_id}}", dependencies=auth)
        @app.get(f"{PREFIX}/account/projects/{{project_id}}/project_allocations/{{allocation_id}}/user_allocations",
                 dependencies=auth)
        @app.get(f"{PREFIX}/account/projects/{{project_id}}/project_allocations/{{allocation_id}}/user_allocations/"
                 f"{{user_allocation_id}}", dependencies=auth)
        def one_allocation(allocation_id: str):
            raise Problem(404, "Not Found", f"no allocation {allocation_id!r}; this service has none")

        @app.put(f"{PREFIX}/compute/job/{{resource_id}}/{{job_id}}", dependencies=auth)
        def update_job(resource_id: str, job_id: str):
            raise Problem(501, "Not Implemented", "a submitted job cannot be changed; cancel it and submit a new one")

        # -- compute -------------------------------------------------------------------------------------------------
        def compute(resource_id: str) -> None:
            if resource_id not in compute_ids:
                raise Problem(404, "Not Found", f"{resource_id!r} is not a compute resource; "
                                                f"choose from {', '.join(compute_ids)}")

        @app.post(f"{PREFIX}/compute/job/{{resource_id}}", dependencies=auth)
        def submit(resource_id: str, spec: dict = Body(...)):
            compute(resource_id)
            try:
                return store.submit(resource_id, spec).as_iri(include_spec=True)
            except SpecError as e:
                raise Problem(400, "Bad Request", str(e)) from None

        @app.get(f"{PREFIX}/compute/status/{{resource_id}}/{{job_id}}", dependencies=auth)
        def job_status(resource_id: str, job_id: str, include_spec: bool = False):
            compute(resource_id)
            job = store.get(resource_id, job_id)
            if job is None:
                raise Problem(404, "Not Found", f"no job {job_id!r} on {resource_id}")
            return job.as_iri(include_spec)

        @app.post(f"{PREFIX}/compute/status/{{resource_id}}", dependencies=auth)
        def job_list(resource_id: str, offset: int = 0, limit: int = 100, historical: bool = False,
                     include_spec: bool = False, filters: Optional[dict] = Body(default=None)):
            compute(resource_id)
            jobs = store.list(resource_id, historical)[max(0, offset):max(0, offset) + max(0, limit)]
            return [j.as_iri(include_spec) for j in jobs]

        @app.delete(f"{PREFIX}/compute/cancel/{{resource_id}}/{{job_id}}", dependencies=auth, status_code=204)
        def cancel(resource_id: str, job_id: str):
            compute(resource_id)
            if store.cancel(resource_id, job_id) is None:
                raise Problem(404, "Not Found", f"no job {job_id!r} on {resource_id}")
            return Response(status_code=204)

        # -- filesystem: done at once, reported as a finished task ---------------------------------------------------
        def task(request: Request, resource_id: str, command: str, args: dict, work: Callable[[object], object],
                 status_code: int = 200) -> JSONResponse:
            if resource_id not in stores:
                raise Problem(404, "Not Found", f"{resource_id!r} is not a storage resource; use "
                                                f"{' or '.join(stores)}")
            st, fs = stores[resource_id]
            if st.commands is not None and command not in st.commands:
                raise Problem(501, "Not Implemented", f"filesystem/{command} is not offered on {st.id}"
                              + (" (files there are written once)" if st.write_once else ""))
            try:
                done = {"status": "completed", "result": {"output": work(fs)}}
            except Refused as e:
                raise Problem(403, "Forbidden", str(e)) from None
            except ValueError as e:                     # a bad argument (mode, compression, pattern)
                raise Problem(400, "Bad Request", str(e)) from None
            except OSError as e:
                done = {"status": "failed", "result": {"error": f"{type(e).__name__}: {e.strerror or e}"}}
            tid = uuid.uuid4().hex
            with tasks_lock:
                tasks[tid] = {"id": tid, **done, "command": {"router": "filesystem", "command": command, "args": args}}
                while len(tasks) > MAX_TASKS:
                    tasks.popitem(last=False)
            return JSONResponse(status_code=status_code,
                                content={"task_id": tid, "task_uri": f"{base(request)}/task/{tid}"})

        def skip(*_a, **_k):                 # a route that this version does not have
            return lambda f: f
        v1_read, v1_rm = (skip, skip) if v2 else (app.get, app.delete)

        @v1_read(f"{PREFIX}/filesystem/ls/{{resource_id}}", dependencies=auth)
        def fs_ls(request: Request, resource_id: str, path: str = "", showHidden: bool = False,
                  show_hidden: bool = False):
            hidden = showHidden or show_hidden
            return task(request, resource_id, "ls", {"path": path}, lambda files: files.ls(path, hidden))

        @v1_read(f"{PREFIX}/filesystem/view/{{resource_id}}", dependencies=auth)
        def fs_view(request: Request, resource_id: str, path: str = "", size: int = 5 * 1024 * 1024, offset: int = 0):
            return task(request, resource_id, "view", {"path": path}, lambda files: files.view(path, size, offset))

        def head_or_tail(request, resource_id, path, lines, bytes_, tail, skip):
            if lines is not None and bytes_ is not None:
                raise Problem(400, "Bad Request", "give lines or bytes, not both")
            command = "tail" if tail else "head"
            if bytes_ is not None:
                return task(request, resource_id, command, {"path": path, "bytes": bytes_},
                            lambda files: files.bytes(path, bytes_, tail=tail, skip=skip))
            n = 10 if lines is None else lines
            return task(request, resource_id, command, {"path": path, "lines": n},
                        lambda files: files.lines(path, n, tail=tail, skip=skip))

        @v1_read(f"{PREFIX}/filesystem/head/{{resource_id}}", dependencies=auth)
        def fs_head(request: Request, resource_id: str, path: str = "", lines: Optional[int] = Query(None, ge=0),
                    bytes: Optional[int] = Query(None, ge=0),  # noqa: A002 -- the specification's name
                    skipTrailing: bool = False):
            return head_or_tail(request, resource_id, path, lines, bytes, tail=False, skip=skipTrailing)

        @v1_read(f"{PREFIX}/filesystem/tail/{{resource_id}}", dependencies=auth)
        def fs_tail(request: Request, resource_id: str, path: str = "", lines: Optional[int] = Query(None, ge=0),
                    bytes: Optional[int] = Query(None, ge=0),  # noqa: A002
                    skipHeading: bool = False):
            return head_or_tail(request, resource_id, path, lines, bytes, tail=True, skip=skipHeading)

        @v1_read(f"{PREFIX}/filesystem/stat/{{resource_id}}", dependencies=auth)
        def fs_stat(request: Request, resource_id: str, path: str = "", dereference: bool = False):
            return task(request, resource_id, "stat", {"path": path}, lambda files: files.stat(path, dereference))

        @app.post(f"{PREFIX}/filesystem/mkdir/{{resource_id}}", dependencies=auth)
        def fs_mkdir(request: Request, resource_id: str, body: dict = Body(...)):
            path, parent = body.get("path") or "", bool(body.get("parent", False))
            return task(request, resource_id, "mkdir", {"path": path}, lambda files: files.mkdir(path, parent), 201)

        @app.post(f"{PREFIX}/filesystem/upload/{{resource_id}}", dependencies=auth)
        async def fs_upload(request: Request, resource_id: str, path: str = Query(default=""),
                            file: UploadFile = File(...)):
            if not path:
                raise Problem(400, "Bad Request", "give the path of the file to write")
            data = await file.read()
            return task(request, resource_id, "upload", {"path": path}, lambda files: files.upload(path, data))

        @v1_read(f"{PREFIX}/filesystem/download/{{resource_id}}", dependencies=auth)
        def fs_download(request: Request, resource_id: str, path: str = ""):
            return task(request, resource_id, "download", {"path": path}, lambda files: files.download(path))

        @v1_read(f"{PREFIX}/filesystem/checksum/{{resource_id}}", dependencies=auth)
        def fs_checksum(request: Request, resource_id: str, path: str = ""):
            return task(request, resource_id, "checksum", {"path": path}, lambda files: files.checksum(path))

        @v1_read(f"{PREFIX}/filesystem/file/{{resource_id}}", dependencies=auth)
        def fs_file(request: Request, resource_id: str, path: str = ""):
            return task(request, resource_id, "file", {"path": path}, lambda files: files.file(path))

        @v1_rm(f"{PREFIX}/filesystem/rm/{{resource_id}}", dependencies=auth)
        def fs_rm(request: Request, resource_id: str, path: str = ""):
            return task(request, resource_id, "rm", {"path": path}, lambda files: removed(files, path))

        def removed(files, path: str) -> str:
            done = files.rm(path)
            log.info("filesystem rm: %s", done)         # every removal is in the service log
            return done

        if v2:                                          # the reads and rm take their arguments in a JSON body
            def post(command: str, work: Callable[[object, dict], object]) -> None:
                @app.post(f"{PREFIX}/filesystem/{command}/{{resource_id}}", dependencies=auth, name=f"fs_{command}")
                def route(request: Request, resource_id: str, body: dict = Body(...)):
                    path = body.get("path") or ""
                    return task(request, resource_id, command, {"path": path}, lambda files: work(files, body))

            post("ls", lambda files, b: files.ls(b.get("path") or "", bool(b.get("showHidden"))))
            post("view", lambda files, b: files.view(b.get("path") or "", int(b.get("size") or MAX_VIEW),
                                              int(b.get("offset") or 0)))
            post("stat", lambda files, b: files.stat(b.get("path") or "", bool(b.get("dereference"))))
            post("download", lambda files, b: files.download(b.get("path") or ""))
            post("checksum", lambda files, b: files.checksum(b.get("path") or ""))
            post("file", lambda files, b: files.file(b.get("path") or ""))
            post("rm", lambda files, b: removed(files, b.get("path") or ""))

            @app.post(f"{PREFIX}/filesystem/head/{{resource_id}}", dependencies=auth)
            def fs_head_v2(request: Request, resource_id: str, body: dict = Body(...)):
                return head_or_tail(request, resource_id, body.get("path") or "", body.get("lines"),
                                    body.get("bytes"), tail=False, skip=bool(body.get("skipTrailing")))

            @app.post(f"{PREFIX}/filesystem/tail/{{resource_id}}", dependencies=auth)
            def fs_tail_v2(request: Request, resource_id: str, body: dict = Body(...)):
                return head_or_tail(request, resource_id, body.get("path") or "", body.get("lines"),
                                    body.get("bytes"), tail=True, skip=bool(body.get("skipHeading")))

            # -- v2 only: who the token belongs to, and where the user may keep files -----------------------------
            @app.get(f"{PREFIX}/account/whoami", dependencies=auth)
            def whoami():
                return {"username": cfg.user}

            def storage_resource(resource_id: str):
                if resource_id not in stores:
                    raise Problem(404, "Not Found", f"{resource_id!r} is not a storage resource; use "
                                                    f"{' or '.join(stores)}")
                return stores[resource_id]

            @app.get(f"{PREFIX}/storage/locations/{{resource_id}}", dependencies=auth)
            def storage_locations(resource_id: str, logicalpath: Optional[str] = None, intent: Optional[str] = None,
                                  project: Optional[str] = None, allocation: Optional[str] = None):
                st, fs = storage_resource(resource_id)
                if logicalpath not in (None, st.logical_name):
                    return []
                return [{"logical_name": st.logical_name, "path": str(r), "filesystem": st.filesystem or None,
                         "shared": False, "purge_policy_days": None,
                         "access": {"read": os.access(r, os.R_OK), "write": os.access(r, os.W_OK),
                                    "execute": os.access(r, os.X_OK)}} for r in fs.roots]

            @app.get(f"{PREFIX}/storage/access-endpoints/{{resource_id}}", dependencies=auth)
            def storage_access_endpoints(resource_id: str, protocol: Optional[str] = None,
                                         endpoint_id: Optional[str] = None):
                st, _ = storage_resource(resource_id)       # how to reach the storage directly, for large data
                return [{"resource_id": st.id, **e} for e in st.access_endpoints
                        if protocol in (None, e.get("protocol")) and endpoint_id in (None, e.get("id"))]

        def source(body: dict) -> str:
            return body.get("path") or body.get("source_path") or ""

        def need(body: dict, key: str) -> str:
            if not body.get(key):
                raise Problem(422, "Unprocessable Entity", f"the body needs {key}")
            return body[key]

        @app.post(f"{PREFIX}/filesystem/cp/{{resource_id}}", dependencies=auth)
        def fs_cp(request: Request, resource_id: str, body: dict = Body(...)):
            src, dst = source(body), need(body, "target_path")
            return task(request, resource_id, "cp", {"path": src, "target_path": dst},
                        lambda files: files.cp(src, dst, bool(body.get("dereference", False))), 201)

        @app.post(f"{PREFIX}/filesystem/mv/{{resource_id}}", dependencies=auth)
        def fs_mv(request: Request, resource_id: str, body: dict = Body(...)):
            src, dst = source(body), need(body, "target_path")
            return task(request, resource_id, "mv", {"path": src, "target_path": dst}, lambda files: files.mv(src, dst), 201)

        @app.post(f"{PREFIX}/filesystem/symlink/{{resource_id}}", dependencies=auth)
        def fs_symlink(request: Request, resource_id: str, body: dict = Body(...)):
            src, link = source(body), need(body, "link_path")
            return task(request, resource_id, "symlink", {"path": src, "link_path": link},
                        lambda files: files.symlink(src, link), 201)

        @app.post(f"{PREFIX}/filesystem/compress/{{resource_id}}", dependencies=auth)
        def fs_compress(request: Request, resource_id: str, body: dict = Body(...)):
            src, dst = source(body), need(body, "target_path")
            return task(request, resource_id, "compress", {"path": src, "target_path": dst},
                        lambda files: files.compress(src, dst, body.get("match_pattern"), bool(body.get("dereference", False)),
                                               compression(body)), 201)

        @app.post(f"{PREFIX}/filesystem/extract/{{resource_id}}", dependencies=auth)
        def fs_extract(request: Request, resource_id: str, body: dict = Body(...)):
            src, dst = source(body), need(body, "target_path")
            return task(request, resource_id, "extract", {"path": src, "target_path": dst},
                        lambda files: files.extract(src, dst, compression(body)), 201)

        def fs_missing(command: str, resource_id: str):
            if command in ("ls", "view", "head", "tail", "stat", "mkdir", "upload", "download", "checksum", "file", "rm",
                           "cp", "mv", "symlink", "compress", "extract"):
                raise Problem(405, "Method Not Allowed", f"filesystem/{command} is offered, with another method")
            raise Problem(501, "Not Implemented", f"filesystem/{command} is not offered by this service")

        for method in ("GET", "POST", "PUT", "DELETE"):    # one route per method: each needs its own operation id
            app.add_api_route(f"{PREFIX}/filesystem/{{command}}/{{resource_id}}", fs_missing, methods=[method],
                              dependencies=auth, operation_id=f"fs_missing_{method.lower()}", include_in_schema=False)

        # -- tasks ---------------------------------------------------------------------------------------------------
        @app.get(f"{PREFIX}/task/{{task_id}}", dependencies=auth)
        def get_task(task_id: str):
            with tasks_lock:
                t = tasks.get(task_id)
            if t is None:
                raise Problem(404, "Not Found", f"no task {task_id!r} (results are kept in memory, for a while)")
            return t

        @app.delete(f"{PREFIX}/task/{{task_id}}", dependencies=auth)
        def delete_task(task_id: str):
            with tasks_lock:
                if tasks.pop(task_id, None) is None:
                    raise Problem(404, "Not Found", f"no task {task_id!r}")
            return f"task {task_id} deleted"         # the specification answers with a string

        @app.get(f"{PREFIX}/task", dependencies=auth)
        def list_tasks():
            with tasks_lock:
                return list(tasks.values())

        return app

    for version in VERSIONS:
        root.mount(f"/api/{version}", version_app(version))
    return root

