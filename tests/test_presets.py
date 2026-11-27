"""Presets: one variable selects a file of settings; the environment still wins, and nothing is expanded but $USER
and $HOME."""
import getpass
import warnings
from pathlib import Path

import pytest

from hependpoints import site
from hependpoints.eaf import EAFEndpoint


def write(tmp_path, text):
    p = tmp_path / "mine.env"
    p.write_text(text)
    return p


def test_a_preset_file_sets_defaults_and_the_environment_wins(tmp_path, monkeypatch):
    p = write(tmp_path, "# comment\n\nHEPEP_EAF_SLICES = 1g.10gb\nHEPEP_EAF_CPU_IMAGE=img\n"
                        "HEPEP_EAF_WORKDIR=/data/$USER/x/${USER}\nHEPEP_EAF_HUB=$HOME/$OTHER\n")
    monkeypatch.setenv("HEPEP_PRESET", str(p))
    assert site.setting("HEPEP_EAF_SLICES") == "1g.10gb"
    user = getpass.getuser()
    assert site.setting("HEPEP_EAF_WORKDIR") == f"/data/{user}/x/{user}"
    assert site.setting("HEPEP_EAF_HUB") == f"{Path.home()}/$OTHER"                # only $USER and $HOME
    monkeypatch.setenv("HEPEP_EAF_CPU_IMAGE", "mine")
    assert site.setting("HEPEP_EAF_CPU_IMAGE") == "mine"                            # the environment wins
    assert site.require("HEPEP_NOT_SET", "HEPEP_EAF_SLICES") == "1g.10gb"
    assert site.setting("HEPEP_NOT_SET", "d") == "d"


def test_a_preset_reaches_the_endpoints(tmp_path, monkeypatch):
    shared = tmp_path / "shared"
    p = write(tmp_path, f"HEPEP_EAF_SHARED_PREFIX={shared}\nHEPEP_EAF_WORKDIR={shared}/jobs\n"
                        f"HEPEP_STATE_DIR={tmp_path}/state\nHEPEP_EAF_SLICES=1g.10gb\nHEPEP_EAF_IDLE_STOP=inline\n")
    monkeypatch.setenv("HEPEP_PRESET", str(p))
    monkeypatch.delenv("HEPEP_STATE_DIR")                       # set by the test setup; it would win over the preset
    ep = EAFEndpoint(hub_client=object())
    assert ep.workdir == f"{shared}/jobs" and ep.slices == ("1g.10gb",) and ep.idle_stop == "inline"
    assert ep.state.root == tmp_path / "state" / "eaf"


def test_bad_presets_are_refused(tmp_path, monkeypatch):
    monkeypatch.setenv("HEPEP_PRESET", "no-such-preset")
    with pytest.raises(site.SiteConfigError, match="no preset 'no-such-preset'; shipped: .*example"):
        site.setting("HEPEP_EAF_SLICES")
    monkeypatch.setenv("HEPEP_PRESET", str(write(tmp_path, "PATH=/usr/bin\n")))
    with pytest.raises(site.SiteConfigError, match="mine.env:1: expected HEPEP_"):
        site.setting("HEPEP_EAF_SLICES")
    monkeypatch.setenv("HEPEP_PRESET", str(tmp_path / "missing.env"))
    with pytest.raises(site.SiteConfigError, match="missing.env"):
        site.setting("HEPEP_EAF_SLICES")


def test_shipped_presets_parse_and_keep_out_of_home():
    assert "example" in site.presets()
    for name in site.presets():
        values = site.read_preset(site.preset_path(name))
        assert values, name
        for key, value in values.items():
            assert not value.startswith(("~", str(Path.home()))), (name, key)


def test_a_state_dir_in_home_warns(monkeypatch, tmp_path):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("HEPEP_STATE_DIR", str(tmp_path / "state"))
    with pytest.warns(UserWarning, match="inside the home directory"):
        site.state_root()
    monkeypatch.setenv("HEPEP_STATE_DIR", str(tmp_path.parent / "elsewhere"))
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        site.state_root()
