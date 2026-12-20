# Repository Coverage

[Full report](https://htmlpreview.github.io/?https://github.com/godatadriven/dbt-bouncer/blob/python-coverage-comment-action-data/htmlcov/index.html)

| Name                                                        |    Stmts |     Miss |   Branch |   BrPart |    Cover |   Missing |
|------------------------------------------------------------ | -------: | -------: | -------: | -------: | -------: | --------: |
| src/dbt\_bouncer/\_\_init\_\_.py                            |       13 |        0 |        4 |        0 |     100% |           |
| src/dbt\_bouncer/artifact\_parsers/info\_schema.py          |      113 |        0 |       28 |        0 |     100% |           |
| src/dbt\_bouncer/artifact\_parsers/parser.py                |      182 |        0 |       58 |        0 |     100% |           |
| src/dbt\_bouncer/artifact\_types.py                         |      199 |        0 |        0 |        0 |     100% |           |
| src/dbt\_bouncer/check\_framework/\_\_init\_\_.py           |        5 |        0 |        0 |        0 |     100% |           |
| src/dbt\_bouncer/check\_framework/base.py                   |       38 |        0 |        2 |        0 |     100% |           |
| src/dbt\_bouncer/check\_framework/context.py                |      100 |        0 |       38 |        0 |     100% |           |
| src/dbt\_bouncer/check\_framework/decorator.py              |      122 |        0 |       40 |        0 |     100% |           |
| src/dbt\_bouncer/check\_framework/exceptions.py             |        8 |        0 |        0 |        0 |     100% |           |
| src/dbt\_bouncer/checks/catalog/check\_catalog\_seeds.py    |       49 |        0 |       30 |        0 |     100% |           |
| src/dbt\_bouncer/checks/catalog/check\_catalog\_sources.py  |       16 |        0 |        8 |        0 |     100% |           |
| src/dbt\_bouncer/checks/catalog/columns/\_\_init\_\_.py     |        0 |        0 |        0 |        0 |     100% |           |
| src/dbt\_bouncer/checks/catalog/columns/description.py      |       57 |        0 |       34 |        0 |     100% |           |
| src/dbt\_bouncer/checks/catalog/columns/naming.py           |       36 |        0 |       20 |        0 |     100% |           |
| src/dbt\_bouncer/checks/catalog/columns/tests.py            |       24 |        0 |       12 |        0 |     100% |           |
| src/dbt\_bouncer/checks/info\_schema/columns.py             |      116 |        0 |       62 |        0 |     100% |           |
| src/dbt\_bouncer/checks/info\_schema/grain.py               |       16 |        0 |        6 |        0 |     100% |           |
| src/dbt\_bouncer/checks/info\_schema/query.py               |       12 |        0 |        2 |        0 |     100% |           |
| src/dbt\_bouncer/checks/info\_schema/sources.py             |       11 |        0 |        4 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/check\_exposures.py        |       56 |        0 |       26 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/check\_lineage.py          |       37 |        0 |       16 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/check\_macros.py           |      144 |        0 |       74 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/check\_metadata.py         |       10 |        0 |        2 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/check\_seeds.py            |       59 |        0 |       22 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/check\_semantic\_models.py |       14 |        0 |        8 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/check\_snapshots.py        |       55 |        0 |       26 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/check\_tests.py            |       35 |        0 |       18 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/check\_unit\_tests.py      |       31 |        0 |       18 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/models/\_\_init\_\_.py     |        0 |        0 |        0 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/models/\_test\_metadata.py |       23 |        0 |        6 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/models/access.py           |       55 |        0 |       24 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/models/code.py             |      145 |        0 |       70 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/models/columns.py          |      191 |        0 |       94 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/models/description.py      |       56 |        0 |       26 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/models/directories.py      |       70 |        0 |       36 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/models/lineage.py          |      107 |        0 |       48 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/models/meta.py             |       23 |        0 |        6 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/models/naming.py           |       21 |        0 |        8 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/models/tags.py             |       59 |        0 |       32 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/models/tests.py            |      101 |        0 |       44 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/models/versioning.py       |       29 |        0 |       14 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/sources/\_\_init\_\_.py    |        0 |        0 |        0 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/sources/description.py     |       15 |        0 |        4 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/sources/directories.py     |       47 |        0 |       14 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/sources/freshness.py       |       11 |        0 |        4 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/sources/lineage.py         |       36 |        0 |       10 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/sources/loader.py          |        5 |        0 |        2 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/sources/meta.py            |       32 |        0 |        8 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/sources/naming.py          |        9 |        0 |        2 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/sources/tags.py            |       16 |        0 |       10 |        0 |     100% |           |
| src/dbt\_bouncer/checks/manifest/sources/tests.py           |        8 |        0 |        2 |        0 |     100% |           |
| src/dbt\_bouncer/checks/run\_results/check\_run\_results.py |       18 |        0 |        6 |        0 |     100% |           |
| src/dbt\_bouncer/cli/\_\_init\_\_.py                        |        3 |        0 |        0 |        0 |     100% |           |
| src/dbt\_bouncer/cli/baseline/\_\_init\_\_.py               |       26 |        0 |        0 |        0 |     100% |           |
| src/dbt\_bouncer/cli/baseline/utils.py                      |       30 |        0 |        2 |        0 |     100% |           |
| src/dbt\_bouncer/cli/explain/\_\_init\_\_.py                |       25 |        0 |        6 |        0 |     100% |           |
| src/dbt\_bouncer/cli/explain/utils.py                       |       57 |        0 |       18 |        0 |     100% |           |
| src/dbt\_bouncer/cli/init/\_\_init\_\_.py                   |       48 |        0 |       10 |        0 |     100% |           |
| src/dbt\_bouncer/cli/init/utils.py                          |       38 |        0 |        6 |        0 |     100% |           |
| src/dbt\_bouncer/cli/list/\_\_init\_\_.py                   |       18 |        0 |        4 |        0 |     100% |           |
| src/dbt\_bouncer/cli/list/utils.py                          |       44 |        0 |       12 |        0 |     100% |           |
| src/dbt\_bouncer/cli/mcp/\_\_init\_\_.py                    |       12 |        0 |        0 |        0 |     100% |           |
| src/dbt\_bouncer/cli/mcp/server.py                          |       85 |        0 |       20 |        0 |     100% |           |
| src/dbt\_bouncer/cli/run/\_\_init\_\_.py                    |       20 |        0 |        0 |        0 |     100% |           |
| src/dbt\_bouncer/cli/run/utils.py                           |      161 |        0 |       56 |        0 |     100% |           |
| src/dbt\_bouncer/cli/studio/\_\_init\_\_.py                 |       31 |        0 |       10 |        0 |     100% |           |
| src/dbt\_bouncer/cli/studio/utils.py                        |      143 |        0 |       68 |        0 |     100% |           |
| src/dbt\_bouncer/cli/utils.py                               |        5 |        0 |        0 |        0 |     100% |           |
| src/dbt\_bouncer/cli/validate/\_\_init\_\_.py               |       32 |        0 |        8 |        0 |     100% |           |
| src/dbt\_bouncer/configuration\_file/\_\_init\_\_.py        |        0 |        0 |        0 |        0 |     100% |           |
| src/dbt\_bouncer/configuration\_file/parser.py              |       57 |        0 |       10 |        0 |     100% |           |
| src/dbt\_bouncer/configuration\_file/validator.py           |      467 |        0 |      190 |        0 |     100% |           |
| src/dbt\_bouncer/context.py                                 |       62 |        0 |        0 |        0 |     100% |           |
| src/dbt\_bouncer/enums.py                                   |      251 |        0 |        0 |        0 |     100% |           |
| src/dbt\_bouncer/exceptions.py                              |        6 |        0 |        0 |        0 |     100% |           |
| src/dbt\_bouncer/executor.py                                |       60 |        0 |       18 |        0 |     100% |           |
| src/dbt\_bouncer/json\_utils.py                             |       37 |        0 |       12 |        0 |     100% |           |
| src/dbt\_bouncer/main.py                                    |       33 |        0 |        8 |        0 |     100% |           |
| src/dbt\_bouncer/presets/\_\_init\_\_.py                    |       14 |        0 |        2 |        0 |     100% |           |
| src/dbt\_bouncer/regression.py                              |       43 |        0 |       12 |        0 |     100% |           |
| src/dbt\_bouncer/reporting/\_\_init\_\_.py                  |        0 |        0 |        0 |        0 |     100% |           |
| src/dbt\_bouncer/reporting/formatters.py                    |      109 |        0 |       48 |        0 |     100% |           |
| src/dbt\_bouncer/reporting/github\_pr\_comment.py           |       90 |        0 |       20 |        0 |     100% |           |
| src/dbt\_bouncer/reporting/logger.py                        |       39 |        0 |        6 |        0 |     100% |           |
| src/dbt\_bouncer/reporting/reporter.py                      |      104 |        0 |       32 |        0 |     100% |           |
| src/dbt\_bouncer/runner.py                                  |      294 |        0 |      118 |        0 |     100% |           |
| src/dbt\_bouncer/selectors.py                               |      146 |        0 |       66 |        0 |     100% |           |
| src/dbt\_bouncer/sql\_utils.py                              |      102 |        0 |       50 |        0 |     100% |           |
| src/dbt\_bouncer/testing.py                                 |       92 |        0 |       26 |        0 |     100% |           |
| src/dbt\_bouncer/types.py                                   |       92 |        0 |       38 |        0 |     100% |           |
| src/dbt\_bouncer/utils.py                                   |      445 |        0 |      172 |        0 |     100% |           |
| src/dbt\_bouncer/version.py                                 |        2 |        0 |        0 |        0 |     100% |           |
| **TOTAL**                                                   | **5958** |    **0** | **2076** |    **0** | **100%** |           |


## Setup coverage badge

Below are examples of the badges you can use in your main branch `README` file.

### Direct image

[![Coverage badge](https://raw.githubusercontent.com/godatadriven/dbt-bouncer/python-coverage-comment-action-data/badge.svg)](https://htmlpreview.github.io/?https://github.com/godatadriven/dbt-bouncer/blob/python-coverage-comment-action-data/htmlcov/index.html)

This is the one to use if your repository is private or if you don't want to customize anything.

### [Shields.io](https://shields.io) Json Endpoint

[![Coverage badge](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/godatadriven/dbt-bouncer/python-coverage-comment-action-data/endpoint.json)](https://htmlpreview.github.io/?https://github.com/godatadriven/dbt-bouncer/blob/python-coverage-comment-action-data/htmlcov/index.html)

Using this one will allow you to [customize](https://shields.io/endpoint) the look of your badge.
It won't work with private repositories. It won't be refreshed more than once per five minutes.

### [Shields.io](https://shields.io) Dynamic Badge

[![Coverage badge](https://img.shields.io/badge/dynamic/json?color=brightgreen&label=coverage&query=%24.message&url=https%3A%2F%2Fraw.githubusercontent.com%2Fgodatadriven%2Fdbt-bouncer%2Fpython-coverage-comment-action-data%2Fendpoint.json)](https://htmlpreview.github.io/?https://github.com/godatadriven/dbt-bouncer/blob/python-coverage-comment-action-data/htmlcov/index.html)

This one will always be the same color. It won't work for private repos. I'm not even sure why we included it.

## What is that?

This branch is part of the
[python-coverage-comment-action](https://github.com/marketplace/actions/python-coverage-comment)
GitHub Action. All the files in this branch are automatically generated and may be
overwritten at any moment.