# ProspectSignal v3 pipeline

Loads public Texas Railroad Commission data for the 12 target counties.
The plan and rules for this rebuild are in the project's master prompt.

- `prospect_signal/counties.py`: the target counties and their verified codes.
- `prospect_signal/dsv.py`: streaming reader for RRC delimited dumps.
- `prospect_signal/mft_probe.py`: checks that an automated browser can download from the RRC file portal.

Run the tests with `python -m pytest -q` from this folder.
