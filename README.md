# Config manager

## Getting started

`make dev-up` starts the full development stack in Docker, including the async
backend. The steps below are for running Config Manager directly on your machine.

From the repository directory, install and activate the Node.js version pinned
in `.nvmrc` using nvm:

```sh
nvm install
nvm use
```

Create and activate a Python 3.14 virtual environment (3.14.11 or later in
the 3.14 series), then run:

    make init

Create a local development postgres db

    createdb config_manager

Create or update db schema

    make upgrade-db

### Optional: work on the async backend locally

A separate checkout is useful when developing Config Manager and async together;
`make dev-up` does not need one. To use a separate backend, run Config Manager
with `make run` and start the backend from its own checkout:

```sh
cd ..
git clone https://github.com/digital-land/async-request-backend.git
cd async-request-backend
```

Before starting it, check that `request-api` publishes `127.0.0.1:8000:8000` in
its `docker-compose.yml`. With Docker running:

```sh
docker compose up -d --build
```

This builds the API and worker from your checkout and starts the database and
LocalStack. Rerun the command after backend changes to rebuild it. Run one backend
stack at a time to avoid port and container-name conflicts.

`make run` uses `http://localhost:8000` by default. You can also set the endpoint
explicitly in Config Manager's `.env`:

```dotenv
REQUEST_API_BASE_URL=http://localhost:8000
```

### Run config-manager

Return to the config-manager directory and run:

    make run

`DevelopmentConfig` disables login and token signing by default. To test sign-in,
set `AUTHENTICATION_ON=true` in your local `.env` and restart Flask. You also need
`AUTH_JWT_PRIVATE_KEY`, `INTERNAL_ACCESS_CLIENT_ID`, `INTERNAL_ACCESS_CLIENT_SECRET`
and a registered `INTERNAL_ACCESS_CALLBACK_URL` ending in `/auth/authorize`.
Production always enables authentication.

For ALB sign-in, replace the secret and callback URL with `ALB_ARN`
from AWS. Match `INTERNAL_ACCESS_CLIENT_ID` and `INTERNAL_ACCESS_ISSUER` to the
listener. For sign-out, set `INTERNAL_ACCESS_ALB_COOKIE_NAME` if the listener
uses a custom name (default `AWSELBAuthSessionCookie`). Forward `x-amzn-oidc-data`,
Host, Origin and Sec-Fetch-Site, and allow HTTPS to
`public-keys.auth.elb.<region>.amazonaws.com` for signature verification.

`make dev-up` pulls the published async API image and sets
`AUTHENTICATION_ON=false`. To develop the backend too, use the optional checkout
steps above.

To test GitHub App repository operations locally, set the following in `.env`:

    GITHUB_APP_ID=[github app id]
    GITHUB_APP_INSTALLATION_ID=[installation id]
    GITHUB_APP_PRIVATE_KEY=[base64 encoded private key for github app]
    CONFIG_REPO_BRANCH=[the config repo branch this app pushes to]

Speak to @ashimali about where to find the above

## Updating Python dependencies

This project uses [pip-tools](https://pypi.org/project/pip-tools/). Run
`make reqs` on Linux with the project's Python version to regenerate both
lockfiles. On Apple Silicon, compiling directly on macOS can omit SQLAlchemy's
Linux dependency on `greenlet`.

Add runtime dependencies to [requirements.in](requirements/requirements.in)
and test or development tools to [dev-requirements.in](requirements/dev-requirements.in).
The development file uses `-c requirements.txt` to match runtime versions.
After regenerating the lockfiles, run `make sync` in your virtual environment.
The production image checks the installed dependencies and removes pip and its
bootstrap wheel. Use the development image for interactive package installation.

## Frontend build

This project uses the [@digital-land-gov-uk/digital-land-frontend](https://github.com/digital-land/digital-land-frontend) npm package to manage frontend asset compilation and copying.

`make init` uses `npm install`; CI and Docker use `npm ci`. Both run the
post-install asset build. After changing
dependencies, run `npm install` with the pinned Node version and commit the
updated `package-lock.json` alongside `package.json`.

CI and deployment builds read `.nvmrc`. The main Dockerfile and
`docker-compose.yaml` default to Node 24.22.1. Keep these defaults, `.nvmrc`,
and the package engine requirements aligned when upgrading. Both the frontend
and dev Docker stages use the same official Node image; production uses Python
and contains only the generated frontend assets, without Node or `node_modules`.

To explicitly use the pinned version for Docker or Compose:

```sh
docker build --build-arg NODE_VERSION="$(cat .nvmrc)" -t config-manager .
NODE_VERSION="$(cat .nvmrc)" docker compose up --build
```

The separate `Dockerfile.dev` used by `make dev-up` and
`docker-compose-dev.yaml` is a legacy setup and is not covered by this upgrade.

### How it works

The build process uses [nps (npm-package-scripts)](https://www.npmjs.com/package/nps) to organize build tasks. The base scripts come from digital-land-frontend, with project-specific overrides in [package-scripts.js](package-scripts.js).

### Build tools

- **SASS**: Compiles SCSS to CSS
- **Rollup**: Bundles custom JavaScript files
- **copyfiles**: Copies vendor assets (govuk-frontend, accessible-autocomplete)

### Build commands

Build all assets (runs automatically after `npm install`):
```bash
npm run build
```

Watch for changes during development:
```bash
npm run watch
```

Copy vendor assets:
```bash
npm run copy
```

### Generated files

All static assets are generated during build and output to `application/static/`:
- `application/static/stylesheets/` - Compiled CSS
- `application/static/javascripts/` - Bundled JS
- `application/static/images/` - Image assets
- `application/static/govuk/` - GOV.UK Frontend assets

These directories are git-ignored and should never be committed.

### Project-specific customizations

The [package-scripts.js](package-scripts.js) file extends digital-land-frontend with:
- Custom vendor asset copying (accessible-autocomplete, MOJ components)
- GOV.UK Frontend JavaScript bundle

### Digital Land Frontend Configuration

Frontend build paths are configured in [digital-land-frontend.config.json](digital-land-frontend.config.json). `govukOutputPath` is set to `application/static/` so GOV.UK Frontend fonts and images are copied to `application/static/govuk/assets/`, where the compiled styles expect them.
