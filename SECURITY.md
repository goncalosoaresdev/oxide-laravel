# Security Policy

## Supported Versions

Security fixes are applied to the `main` branch and the latest minor release series across all officially supported PHP (`8.2`, `8.3`, `8.4`) and Laravel (`12.x`, `13.x`) versions.

| Version | Supported |
|---|---|
| `main` / latest `0.x` | Yes |

## Reporting a Vulnerability

**Please do not report security vulnerabilities through public GitHub issues, discussions, or pull requests.**

Instead, please use GitHub's private vulnerability reporting feature:

- Go to the **Security** tab of `goncalosoaresdev/oxide-laravel` and click **"Report a vulnerability"** (GitHub Private Vulnerability Reporting).

Please include as much of the following as possible:

- A clear description of the vulnerability and its potential impact (e.g., cross-request state leak, tenant/context leakage across deliveries, unsafe deserialization, header spoofing, or privilege escalation).
- Steps to reproduce or a minimal proof of concept.
- Affected PHP version, Laravel version, OxidePHP runtime version, and relevant `config/oxide.php` or `OXIDE_*` configuration.

## Disclosure Process

- We aim to acknowledge private reports within **72 hours**.
- Once validated, we will develop and test a fix privately, coordinate a release tag, and publish a GitHub Security Advisory crediting the reporter (unless anonymity is requested).
