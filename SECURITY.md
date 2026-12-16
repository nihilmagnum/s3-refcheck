# Security policy

Security fixes target the latest stable release on
[PyPI](https://pypi.org/project/s3-refcheck/).

## Report a vulnerability

Use [GitHub private vulnerability reporting](https://github.com/nihilmagnum/s3-refcheck/security/advisories/new).
If the form is unavailable, open an issue asking the maintainer to enable
private reporting. Keep vulnerability details out of public issues.

Include the package and SDK versions, the expected behavior and a small
example with synthetic data. Remove credentials, connection strings, signed
URLs and real object keys. Do not attach production reports or database dumps.

If cleanup could delete a referenced object, stop running cleanup and keep
the storage credentials read-only while investigating.
