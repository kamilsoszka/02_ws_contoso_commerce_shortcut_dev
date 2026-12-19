# Security Policy

## Authentication & Secrets Management

- This repository contains **no credentials, personal access tokens, client secrets, or connection strings**.
- All Microsoft Fabric REST API operations authenticate natively via `sempy.fabric.FabricRestClient()` inside the authenticated Fabric Spark session.
- External OneLake Shortcut connections (SharePoint / OneDrive) are decoupled from Git definitions and managed through Fabric connection bindings in the target workspace.

## Reporting a Vulnerability

If you discover a security issue or accidentally exposed configuration artifact, please open a private security advisory on GitHub or contact the repository owner directly before disclosing details publicly.
