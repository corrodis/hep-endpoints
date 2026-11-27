# Presets

A preset sets the defaults of a site or an experiment in one file, so that a user sets one variable:

```bash
export HEPEP_PRESET=<name>        # hependpoints/presets/<name>.env, or the path of a file elsewhere
```

Each line is `HEPEP_<NAME>=value`; `#` starts a comment. `$USER` and `$HOME` in a value are filled in, nothing else is
expanded. A variable set in the environment always wins over the preset, so a user can change one setting without
editing the file. The settings themselves are listed in the package README.

To add a preset for an experiment, copy `example.env` to `<experiment>.env` here and fill it in. Keep job records
and tokens out of the home directory: on shared machines it is small and slow, and the package warns when its job
records land there.

Presets are the one place in the repository where experiment names and site paths are allowed
(`tests/test_no_site_paths.py`).
