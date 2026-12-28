# Security policy

## Report a vulnerability

[Open a private security advisory](https://github.com/debrajrout/walferry/security/advisories/new).
Do not put sensitive details in issues, pull requests or public logs.

Include the affected version or commit, how you run walferry (Docker or a binary), the permissions of the
Postgres role, the impact you saw, and the smallest reproduction you can make with synthetic data. Replace
passwords, connection strings and real rows. If a real credential leaked, revoke and rotate it now.

The maintainer assesses the impact, prepares the fix and agrees on a disclosure date with the reporter.
There is no guaranteed response time and no paid support.

## Deployment notes

- **The HTTP address has no login.** `[http] listen` serves health, status and metrics. By default it listens
  only on `127.0.0.1`. Keep it on a private network. Do not publish it to the internet.
- **Use a dedicated Postgres role** with only `REPLICATION` and `SELECT`. Do not use a superuser.
- **Keep TLS on.** `tls` defaults to `"verify-full"`, which checks the server's certificate and host name.
  Do not turn it off in a shared environment.
- **Keep passwords out of the config file.** Use `password_env` or `password_file`. walferry does not write
  passwords to its logs.
- **Messages contain full rows.** Anyone who can read a topic can read that data. Restrict access to the
  data topics and to the topics that hold saved positions. Encrypt them where your Kafka setup allows it.
