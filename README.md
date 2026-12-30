# Threadline Source CLI

Index a Git project's source and upload source snapshots to Threadline as
files change.

## Installation

Use Python 3.11 or later and Git. In an active virtual environment, install
from the repository checkout.

~~~bash
python -m pip install .
~~~

## Configuration

Set the backend URL and your project's ingestion key before running `watch`.
The CLI reads environment variables. `.threadline.example.yml` lists the
equivalent settings and defaults for reference.

~~~bash
export THREADLINE_BACKEND_URL=http://localhost:8000/api/v1
export THREADLINE_PROJECT_KEY=replace-with-your-project-ingestion-key
~~~

Tune watch behavior with `THREADLINE_WATCH_QUIET_PERIOD_SECONDS`,
`THREADLINE_MAX_UPLOAD_BATCH_SIZE`, and `THREADLINE_UPLOAD_RETRY_SECONDS`.

## Usage

Run from the Git project you want to inspect.

~~~bash
threadline-source status .
threadline-source index .
threadline-source parse path/to/module.py
threadline-source watch .
~~~

`status` shows the Git revision and pending source changes. `index` prints
the project index, `parse` prints metadata for one Python file, and `watch`
uploads updated snapshots while it runs.

## Threadline repositories

- [Backend](https://github.com/Marx0xD/threadline-backend)
- [Python SDK](https://github.com/Marx0xD/threadline-python-sdk)
- [Client](https://github.com/Marx0xD/threadline-client)
- [Source CLI](https://github.com/Marx0xD/threadline-source)
- [Demo application](https://github.com/Marx0xD/threadline-demo-test-app)
