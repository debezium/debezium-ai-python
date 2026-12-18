Changelog
=========

All notable changes to the ``pydebeziumai`` library will be documented in this file.

Version 0.2.0 (2026-12-18)
--------------------------

* **Tooling**: ``tools/setup_jars.py`` targets Debezium 3.8.0.Final and installs the connector(s) selected with ``--connector`` in the direct download mode too (previously only the common engine JARs were installed, causing ``ClassNotFoundException`` for the connector class unless ``--use-maven`` was used).

Version 0.1.0
-------------

*Initial Pre-release*

* **Core Engine**: Implemented Pydantic event serialization and ingestion handlers for JSON stream inputs (``JsonIngestionHandler``) and JPype JVM-based logical replication records (``ConnectIngestionHandler``).
* **Transformation Layer**: Introduced ``DocumentBuilder`` supporting custom ``IdStrategy`` keys and ``ProjectionPolicy`` column projections to map database writes into standard LangChain Document objects.
* **Synchronization Layer**: Implemented ``SyncManager`` supporting exponential retry backoff, hard deletes, soft delete tag updates, and thread-safe dead-letter queueing (``DeadLetterQueue``).
* **Retrieval Integrations**: Added support for standard LangChain retrievers (``create_retriever_tool``) and LangGraph reactive retriever nodes (``create_retriever_node``).
* **Adapters**: Operational support for three vector database adapters: Chroma, PGVector, and Milvus.
