# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- `huc` parameter on `fetch_snotel()` to fetch every SNOTEL station within a
  HUC watershed (e.g. `fetch_snotel(huc="101900", elements=["WTEQ"])`).
- Input validation in `fetch_snotel()`: raises `ValueError` when `elements` is
  empty or when neither `stations` nor `huc` is given.
- Regression tests for HUC fetching and API error handling.

### Changed
- `get_stations()` only sends the `hucs` parameter when a HUC is provided, and
  sends it as a string so HUCs with leading zeros are preserved.
- `get_stations()` default for `station_triplets` is now `None` (falls back to
  all SNOTEL stations) instead of a mutable list default.
- Parallel chunk requests pass arguments to the internal fetch function by
  keyword.

### Fixed
- Failed API requests now raise a clear `ValueError` with the HTTP status code
  in `station_info()`, `get_stations()`, and `fetch_snotel()`. Previously a
  server error with an empty body surfaced as a confusing `JSONDecodeError`.
- `get_stations()` checked the response status only after parsing JSON.
- `include_coords=True` now aligns coordinates to the stations returned by the
  API, fixing a `KeyError` with wildcard triplets and mismatches when a
  station doesn't report the requested element.

## [0.2.2]


3e854e9 (HEAD -> v2, origin/v2) added a small test in dev
608b85f addded fetching by huc. needs testing
fc6e157 (tag: v0.2.2, origin/main, origin/HEAD, main) fix: add missing comma in authors section of pyproject.toml
8233b84 fix: add missing comma in authors section of pyproject.toml
c6a81e3 fix: update version to 0.2.2 and correct author email formatting in pyproject.toml
8efe855 bumbed version for adding contributors
59012da fixed rendering doi error
e3c7051 fix: correct DOI badge link in README
6b6afe6 feat: add CONTRIBUTORS.md and include Eric Gosnell as an author
cde1c53 fix: update DOI badge link in README
99095f2 (tag: v0.2.1) Update test workflow to exclude integration tests in pytest run
8e1d7ce Add pytest markers for integration and slow tests
b60f1ce added header items, Pypi, webpage
7962819 chore: trigger workflow
acf2b62 (tag: v0.2.0) added published install to readme
94c4a30 Add installation step for editable package in docs workflow
b293494 Update documentation for Fetch and Plot APIs: Correct headings and enhance member options
8d68d24 Bump version to 0.2.0 in pyproject.toml
8c40730 Update mkdocs.yml: Correct site description and improve navigation formatting
:...skipping...
3e854e9 (HEAD -> v2, origin/v2) added a small test in dev
608b85f addded fetching by huc. needs testing
fc6e157 (tag: v0.2.2, origin/main, origin/HEAD, main) fix: add missing comma in authors section of pyproject.toml
8233b84 fix: add missing comma in authors section of pyproject.toml
c6a81e3 fix: update version to 0.2.2 and correct author email formatting in pyproject.toml
8efe855 bumbed version for adding contributors
59012da fixed rendering doi error
e3c7051 fix: correct DOI badge link in README
6b6afe6 feat: add CONTRIBUTORS.md and include Eric Gosnell as an author
cde1c53 fix: update DOI badge link in README
99095f2 (tag: v0.2.1) Update test workflow to exclude integration tests in pytest run
8e1d7ce Add pytest markers for integration and slow tests
b60f1ce added header items, Pypi, webpage
7962819 chore: trigger workflow
acf2b62 (tag: v0.2.0) added published install to readme
94c4a30 Add installation step for editable package in docs workflow
b293494 Update documentation for Fetch and Plot APIs: Correct headings and enhance member options
8d68d24 Bump version to 0.2.0 in pyproject.toml
8c40730 Update mkdocs.yml: Correct site description and improve navigation formatting
c5a8353 Refactor fetch.py: Update config import and enhance save_data documentation
f98bb88 Fix typos and improve documentation clarity in basin_summary function
206d6f8 Remove unused import of basin from __init__.py
372cf3c Add initial plot documentation with snotelpy.plot reference
65f8cf6 Refactor documentation for clarity and conciseness; update installation instructions and examples
1172af4 Add example basin image to documentation
30ad627 Add new functions: save_data and basin_summary to README
5796df0 format fixes(no real errors)
5675c77 removed station info
6691cf2 chnaged config from upper to lower
494f4e2  changed to a lower case
b407ced fixed error with finding example
4de3876 rerun tests
c69d684 added urls and clasifyers
f799a4d added plot element timeseries and image for looking good
16f0367 fixed some generated errors
471f0a1 added image for readme and webpage
3dc42e5 simple plotting function
3765838 added titles to examples, cleaned for publishing
95a89e4 added readme as home in mkdocs.yml
70e7c29 updated index wiht readme changes
976f684 readme update of dependencies
babb47c updated index with readme update
cf860c7 added permisson block
2aed45f added to gitignore for sites/
527c767 updated read me, error in get stations collumns
297bd97 added mkdocs yml
4978966 added docs for mkdocs site
31eb3c5 added github activation pages
f3187e5 added coverage folder for workflow
1f6d1e1 moved benchmark to examples, not a test
b62fff8 added tests for save
3beef26 added mock tests for get_stations and station_info
dee9afe added parse dates tests
7639814 added mocks to tests
f237675 removed test_core, no longer needed from newly built tests
182ebf5 added all the tests for fetch_data, and fetch_snotel
919860a added a mock api request for pytests
1891fbb rename Tests/ to tests/ conventional lowercase)
75894bb added missing dependices to toml as well as version update.
c03fe8f Merge pull request #1 from EricGosnell/async-download
fdad4c2 Add benchmark test with 80k data points to test speed up
78e2cf1 Automatically chunk requests across up to 8 threads
8621471 Fix typos in README motivation section
c698a05 (tag: v1.0.0) added more info to examples for presentation
2836a66 added quarto to gitignore
3b93d62 updated version for new readme to testpypi
f2d5c56 updated version for new readme to testpypi
610a53e restored examples to worktree
e1fb455 Update installation instructions and add pytest to development dependencies
a8ee1ee "removed extra cell"
b201082 add pytest to development dependencies
e61633c update installation instructions to include extra index URL for snotelpy
810dfae testpypi ready, presentation ready.
1bed2ae added basin to pytests
79e591f added min max to basin percentiles
486defe changed default climatology dates
b686bc4 added a basin percentile plot vs nomral year
6bebab1 removed docs because nothing was populataing files
0a03070 Refactor fetch_snotel function to comment out debug print statements and update main execution example
e16b9f1 added examples for basin_summary
a249124 Enhance basin_summary docstring and update main execution output
9435070 fixed varible naming error in chunkgen
bffa9da Fix GitHub repository URL in README
7691aa5 fixed some spelling errors and removed some comments in chunk_gen
1b3bcce added elements to installable package.
e12a85a install instructions
e72c19e edited docstring errors
6caf225 added docstrings and some minor bug fixes
470dff1 changed installation instructions for cowork
0ce97f8 refactor basin_summary to improve error handling, update parameters, and enhance climatology calculations, precent of median SWE needs work.
cecd6e5 refactor _fetch_data to remove commented code and clean up data_vars assignment
5cec9bb adding basin
1281f45 changed defaults to None and set inside function
84422f6 changed functions to represent fetch snotel update
8a3e30b added more tests functions
4feca48 added a few tests with pytest
aa4c3c9 added a docs folder for install and start
6ec30b2 moved examples to a folder
266f3ae changed Tests to private tests
64d0f5a started function tests
224312e addding details to readme
46104fa added 2 more dependencies that are begin used by basin
a5b8fea chnaged fetch_data to fetch_snotel
0691bb7  some changes in basin to try and create a panel graph with legend
b4ee5c9 removed fetch_data for fetch snotel
52e2625 added some plot attributes
680084a chnaged to a master function for data pulling and chunking, also added docstrings
b782ad3 example notebook for users/ still building
fb86507 restructuring fetch, and start build of a chunk api request for larger datasets, will be inside fetch_snotel
265014d added uncompleted readme
6578e67 refactor element_timeseries to allow optional ax parameter for better plot handling
445e3fb addded some units for ele, lat/lon
3444b43 adding basin.py witch store basin summary
01a0d19 added coords and elevation data to fetch, if you want as a bool decider.
9fb8686 added markers
67cd30e added some minor bug fixes
5963306 added some date time index edits to build it based on the users choices
9b5a3a8 changed function namefrom swe_timeseries
e9b052e added functionability with swe_timeseries
e12ef1e fixed slight timeseries bugs in parse, and stripupper bug for elements in get_station
149d92c added plot.py
b742983 adding plotfunctions
d733906 wrote the docstrings and getstations handling
f65a7d9 changed config access
74eeccd added ability to load from outside project
ce1a873 added setup package
2d9bde5 updated gitignore
cbaa7bc moved snotepy to src
2a22356 renamed snotelpy_ens to snotelpy
62d136e config changes for yaml import in fetch
1738893 get_stations and station info additions
6d8904a moved elementsyaml to inside ens
f12d66d edited fetch to match config py, also added 2 more functions for info and metadata
e327ee5 edited config to correctly find the path
3419c99 updated file path for elements inside config
b9aae17 adding elementsyaml
159e3a8 deleting missnamed files
6277c48 moved Elements yaml to base
9263a9c removing a extra yamlconvertpy file
41bdf27 add missing import for Config in fetch.py
a7d831a Merge branch 'main' of https://github.com/tavo7876/snotelpy
f793e8a adding license
9ca2a35 added pyproject.toml
b46af08 added .egg and test to gitignore
660bc5b added a refrence folder, contains yaml covert and some api refrence jsons
b90dec9 Delete __init__.py
a3042ea Delete fetch.py
01212f3 Delete ELEMENTS.yaml
5111892 Delete Config.py
57a9ffc changing file format to package project
36f65fa fixed some slight bugs with parse_dates
27f3327 Delete variables.yaml
34f50a5 covnersion for json to ymal specific to sntoel refrence data
5d34ef4 config for file refrence
31c8114 converted yaml refrence complete
f0f868e adding more functionability, still having issue with some durations
c866451 adding main code for fetch_data, and parse dates functions
462c130 adding yaml varibles code map
4c00207 adding init
0441f54 adding git ignore
9835319 adding fetch
dbfb42b first commit