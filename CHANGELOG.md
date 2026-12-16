# Changelog

## 0.4.4 (2026-12-11)

- docs: fix renamed repo URL ([#135](https://github.com/datagouv/api-tabular/pull/135))
- feat: exact next link for aggregation queries ([#129](https://github.com/datagouv/api-tabular/pull/129))
- feat: read indexes from resources_indexes in /profile/ ([#126](https://github.com/datagouv/api-tabular/pull/126))
- feat: stop restricting aggregations and swagger to indexed columns ([#127](https://github.com/datagouv/api-tabular/pull/127))


## 0.4.3 (2026-11-12)

- fix: validate pagination params and reject page_size=0 ([#128](https://github.com/datagouv/api-tabular/pull/128))
- fix(cors): set CORS headers on every response, errors and streams included ([#132](https://github.com/datagouv/api-tabular/pull/132))
- fix(deps): bump aiohttp, pytest and transitive deps to fix vulnerabilities ([#130](https://github.com/datagouv/api-tabular/pull/130))
- fix(docker): leave the dev dependency group out of the image ([#131](https://github.com/datagouv/api-tabular/pull/131))
- fix(query): accept underscored operators on quoted columns in or()/and() ([#133](https://github.com/datagouv/api-tabular/pull/133))


## 0.4.2 (2026-11-05)

- chore(CI): use recommended UV_PUBLISH_TOKEN ([#117](https://github.com/datagouv/api-tabular/pull/117))
- ci: push Docker images to the new container registry ([#123](https://github.com/datagouv/api-tabular/pull/123))
- fix(deps): bump urllib3 to 2.8.0 ([#109](https://github.com/datagouv/api-tabular/pull/109))
- test: mock health check without aioresponses ([#124](https://github.com/datagouv/api-tabular/pull/124))


## 0.4.1 (2026-06-18)

- fix: fix aiohttp version to be compatible with python 3.14


## 0.4.0 (2026-06-18)

- build: simplify Dockerfile ([#115](https://github.com/datagouv/api-tabular/pull/115))
- build: use Python 3.14 ([#113](https://github.com/datagouv/api-tabular/pull/113))
- fix: remove trailing whitespace in changelog ([#116](https://github.com/datagouv/api-tabular/pull/116))
- fix(ci): fix lint check in ci ([#114](https://github.com/datagouv/api-tabular/pull/114))
- fix(ci): fix push on docker registry when no git tag ([#112](https://github.com/datagouv/api-tabular/pull/112))


## 0.3.2 (2026-06-12)

- **feat!: add general allow aggregation config ([#102](https://github.com/datagouv/api-tabular/pull/102))**
  This would allow to allow aggregation entirely, or disallow it but keep
  a list of exceptions.
  :warning: Renamed existing `ALLOW_AGGREGATION` to
  `ALLOW_AGGREGATION_EXCEPTIONS`.
- Allow complex conditions in queries ([#103](https://github.com/datagouv/api-tabular/pull/103))
- ci: build Docker image and push to registry from applicative's CI ([#98](https://github.com/datagouv/api-tabular/pull/98))
- ci: simplify CircleCI config ([#97](https://github.com/datagouv/api-tabular/pull/97))
- docs: improve swaggers ([#92](https://github.com/datagouv/api-tabular/pull/92))
- docs: minor README cleaning
- Encapsulate column names for `columns` parameter ([#107](https://github.com/datagouv/api-tabular/pull/107))
- feat: add ty type checker and fix type errors ([#96](https://github.com/datagouv/api-tabular/pull/96))
- fix: adapt Sentry initialization to fix performance tracking not working ([#91](https://github.com/datagouv/api-tabular/pull/91))
- fix(ci): avoid double publishing by running publish job only on push on main, run lint/tests/build on any push ([#99](https://github.com/datagouv/api-tabular/pull/99))
- fix(lint): fix linting issues ([#110](https://github.com/datagouv/api-tabular/pull/110))
- fix: static * wildcard CORS headers in all responses ([#100](https://github.com/datagouv/api-tabular/pull/100))
- fix: support multi lines for breaking change commits ([#111](https://github.com/datagouv/api-tabular/pull/111))
- Replace `uptime_seconds` with `uptime_since` in health endpoint ([#104](https://github.com/datagouv/api-tabular/pull/104))


## 0.3.1 (2026-01-30)

- docs: clean changelog
- fix: fix Sentry env ([#90](https://github.com/datagouv/api-tabular/pull/90))


## 0.3.0 (2026-01-23)

- chore: add profiles to docker compose to use the local hydra database ([#74](https://github.com/datagouv/api-tabular/pull/74))
- chore: update dependencies ([#80](https://github.com/datagouv/api-tabular/pull/80))
- feat: use gunicorn in production server instead of adev ([#85](https://github.com/datagouv/api-tabular/pull/85))
- fix: fix version of local postgrest in docker compose
- Forbid to download a too large file ([#89](https://github.com/datagouv/api-tabular/pull/89))
- Restructure the repo for easier maintenance ([#87](https://github.com/datagouv/api-tabular/pull/87))
- Use test client in tests ([#88](https://github.com/datagouv/api-tabular/pull/88))


## 0.2.11 (2026-01-06)

- chore: move pyproject optional-dependencies to dependency-groups ([#78](https://github.com/datagouv/api-tabular/pull/78))
- chore: remove trailing slashes in changelog entries
- fix: fix tag_version.sh to work with MacOS ([#77](https://github.com/datagouv/api-tabular/pull/77))
- fix: move aiohttp-devtools to production dependencies ([#84](https://github.com/datagouv/api-tabular/pull/84))
- Handle `null` values in filters ([#82](https://github.com/datagouv/api-tabular/pull/82))
- Lift filter restriction on indexed tables ([#81](https://github.com/datagouv/api-tabular/pull/81))


## 0.2.10 (2025-12-08)

- feat: better sentry config sending envs ([#79](https://github.com/datagouv/api-tabular/pull/79))


## 0.2.9 (2025-11-24)

- Add operators and fix discrepancies ([#76](https://github.com/datagouv/api-tabular/pull/76))
- chore: update docker compose to bump postgrest version from 12 to 14 ([#71](https://github.com/datagouv/api-tabular/pull/71))
- ci: use latest debian version for docker containers in CI ([#70](https://github.com/datagouv/api-tabular/pull/70))
- docs: fix README ([#73](https://github.com/datagouv/api-tabular/pull/73))
- feat: better health check for metrics API ([#72](https://github.com/datagouv/api-tabular/pull/72))
- fix: dynamic version and fix app name in Swagger ([#69](https://github.com/datagouv/api-tabular/pull/69))


## 0.2.8 (2025-10-21)

- docs: fix python versions constraints inconsistencies ([#67](https://github.com/datagouv/api-tabular/pull/67))
- fix: fix version in health check ([#68](https://github.com/datagouv/api-tabular/pull/68))


## 0.2.7 (2025-10-21)

- build: use dynamic versioning with setuptools_scm ([#66](https://github.com/datagouv/api-tabular/pull/66))
- chore: update lock file
- docs: clean changelog to adapt to new tag_version.sh atomated changes
- fix: fix tag_version.sh
- Remove examples to prevent default values ([#64](https://github.com/datagouv/api-tabular/pull/64))
- style: better commit message for tag_version.sh


## 0.2.6 (2025-10-13)

- build: replace bump'r with tag_version.sh script ([#63](https://github.com/datagouv/api-tabular/pull/63))
- build: use uv for lock file and in CI ([#59](https://github.com/datagouv/api-tabular/pull/59))
- chore: add debug steps in CI
- docs: update changelog
- feat: HTTP response 410 on deleted resource ([#56](https://github.com/datagouv/api-tabular/pull/56))
- feat: include dataset information in 410 error message for deleted resources ([#58](https://github.com/datagouv/api-tabular/pull/58))
- Fix CI ([#62](https://github.com/datagouv/api-tabular/pull/62))
- Fix swagger structure according to guidelines ([#60](https://github.com/datagouv/api-tabular/pull/60))
- fix: fix permissions on the tag_version.sh script
- Revert "chore: add debug steps in CI"
- style: better commit message for tag_version.sh
- Update to version 0.2.6.dev for next development cycle

## 0.2.5 (2025-07-21)

- Remove PostgREST version in health endpoint [#43](https://github.com/datagouv/api-tabular/pull/43)
- Better health endpoint [#45](https://github.com/datagouv/api-tabular/pull/45) [#46](https://github.com/datagouv/api-tabular/pull/46)
- Use indexes from resources_exceptions table to allow operations or not [#44](https://github.com/datagouv/api-tabular/pull/44)
- Refactor tests to use the test containers [#48](https://github.com/datagouv/api-tabular/pull/48)
- Use a standard `pyproject.toml` file, use Poetry 2, use a lightweight image with integrated Poetry 2 for linting an build CI jobs, and don't wait for install step before running the tests jobs in CI [#38](https://github.com/datagouv/api-tabular/pull/38) [#54](https://github.com/datagouv/api-tabular/pull/54)
- Add endpoint to see aggregation exceptions [#47](https://github.com/datagouv/api-tabular/pull/47)
- Add endpoint to get data as JSON [#49](https://github.com/datagouv/api-tabular/pull/49)
- Use PostgreSQL 15 for containerized test DB to be iso with prod [#51](https://github.com/datagouv/api-tabular/pull/51)
- Improve the documentation [#52](https://github.com/datagouv/api-tabular/pull/52) and [#53](https://github.com/datagouv/api-tabular/pull/53)

## 0.2.4 (2025-03-20)

- Allow to request specific columns [#42](https://github.com/datagouv/api-tabular/pull/42)

## 0.2.3 (2025-03-19)

- Add PostgREST version in health endpoint [#37](https://github.com/datagouv/api-tabular/pull/37)
- Cast env configs as expected [#39](https://github.com/datagouv/api-tabular/pull/39)
- Fix pagination and total for aggregation queries [#41](https://github.com/datagouv/api-tabular/pull/41)

## 0.2.2 (2024-11-28)

- Handle queries with aggregators [#35](https://github.com/datagouv/api-tabular/pull/35)
- Restrain aggregators to list of specific resources [#36](https://github.com/datagouv/api-tabular/pull/36)

## 0.2.1 (2024-11-21)

- Add healthcheck endpoint [#33](https://github.com/datagouv/api-tabular/pull/33)

## 0.2.0 (2024-11-18)

- Add endpoint to stream a CSV response [#5](https://github.com/etalab/api-tabular/pull/5)
- Make URL in links absolute [#7](https://github.com/etalab/api-tabular/pull/7)
- Add health route [#16](https://github.com/etalab/api-tabular/pull/16)
- Add SERVER NAME and SCHEME config [#17](https://github.com/etalab/api-tabular/pull/17)
- Override config with env [#18](https://github.com/etalab/api-tabular/pull/18)
- Improve swagger and add new filters [#23](https://github.com/datagouv/api-tabular/pull/23)
- Fix error in `process_total` using `Content-Range` when the DB response is not valid [#27](https://github.com/datagouv/api-tabular/pull/27)
- Update CI to build in Python 3.11 instead of Python 3.9, update deprecated CI [#29](https://github.com/datagouv/api-tabular/pull/29)
- Better handling of columns with special characters [#30](https://github.com/etalab/api-tabular/pull/30)
- Update deprecated Sentry methods [#28](https://github.com/datagouv/api-tabular/pull/28)

## 0.1.0
