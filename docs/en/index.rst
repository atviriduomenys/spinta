.. default-role:: literal

.. Spinta documentation master file, created by
   sphinx-quickstart on Wed Jan  8 12:01:54 2020.
   You can adapt this file completely to your liking, but it should at least
   contain the root `toctree` directive.

Spinta documentation!
=====================

Spinta is a tool for managing open and not necessarily open data. It consists
of these main components:

command line tool:
   A command line tool `spinta`, for managing data and metadata.

data publishing server:
   An HTTP server, with an API for publishing data.

These tools work together using same metadata describing data. Metadata is
compatible with DCAT standard, but extended to support describing data at
individual column level.

Metadata format is a simple table consisting of 5 dimension and 10 metadata
columns.

You can open data following these simple steps:

1. Describe your dataset.

   You can automatically inspect your data source using this command::

      spinta inspect sqlite:////data.db -o manifest.xlsx

   This will create a file `manifest.xslx`.

   Then you need to open `manifest.xlsx` using your favorite spreadsheet
   program and fill in missing metadata, specifying which columns you want to
   open.

   While describing your data you can preview how things would look, before
   publishing anything::

      spinta run --mode external manifest.xlsx

   This will read data directly from the data source (`--mode external`) and
   will run a local data publishing server.

2. Publish your dataset.

   When you have your dataset fully described, you can publish you data into
   a data publishing server (assuming you have one up and running)::

      spinta push manifest.xlsx -o https://client@data.example.com

   For this command to work, you need to add client credentials to
   `~/.config/spinta/credentials.cfg` file.

   If you publish through your own script or application, send a
   `POST /<model-path>/:info/last_updated` request after completing a model
   update without errors. Send one request for each such model, including models
   with no changed records. This lets the data catalog track update attempts
   even when the model's changelog has no new entries.

   If you use `spinta push`, it sends these requests automatically at the end of
   a completed push. If a request fails, Spinta logs a warning for that model
   and continues reporting the remaining models.

   Use a bearer token with write permission for the target model. Send an empty
   request body to the model's full API path, for example::

      curl --request POST \
        --header "Authorization: Bearer ${ACCESS_TOKEN}" \
        "https://data.example.com/datasets/gov/example/Country/:info/last_updated"

   A successful request returns `200 OK` with an empty response body. Spinta
   records the current UTC time for the model. The request updates only the
   model's metadata. Continue to send changed records through the usual write
   API. To read the recorded timestamp, send a `GET` request to the same URL
   and check `last_updated_at` in the JSON response. Open models need no
   `getall` scope. For restricted models, the client needs permission to list
   the model's records. An unreadable model returns `404 Not Found` and is
   omitted from dataset and namespace responses. The timestamp
   uses the same UTC timestamp format as the changelog's `_created` field,
   for example `2026-11-30T12:00:00`.

Opening and publishing your data has never been so simple!


.. toctree::
   :maxdepth: 2
   :caption: Manual

   manual/setup/index
   manual/configuration/index
   manual/access
   manual/manifest/index
   manual/functions
   manual/migrations
   manual/accesslog

.. toctree::
   :maxdepth: 2
   :caption: Reference

   reference/components
   reference/commands
   reference/cli

.. toctree::
   :maxdepth: 2
   :caption: Contributing

   contrib/index


Indices and tables
==================

* :ref:`genindex`
* :ref:`modindex`
* :ref:`search`
