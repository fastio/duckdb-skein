/*
 * A host process that is not DuckDB's shell, over DuckDB's C API (test/host/run.sh builds and runs it). It installs
 * its own SIGINT and SIGTERM handlers first, loads the skein extension, listens as a node, runs a query on the node
 * of another process, and exits. It fails when loading the extension replaced its handlers.
 *
 *   host <skein.duckdb_extension> <port of the other node> <directory for data files>
 */
/* sigaction is POSIX, which -std=c11 hides on glibc */
#define _POSIX_C_SOURCE 200809L

#include "duckdb.h"

#include <signal.h>
#include <stdio.h>
#include <string.h>

static volatile sig_atomic_t signals_seen = 0;

static void OnSignal(int signo) {
	(void)signo;
	signals_seen++;
}

static int Run(duckdb_connection connection, const char *sql) {
	duckdb_result result;
	if (duckdb_query(connection, sql, &result) == DuckDBError) {
		fprintf(stderr, "host: %s\n  failed: %s\n", sql, duckdb_result_error(&result));
		duckdb_destroy_result(&result);
		return 0;
	}
	duckdb_destroy_result(&result);
	return 1;
}

static int HandlerIsOurs(int signo) {
	struct sigaction current;
	if (sigaction(signo, NULL, &current) != 0) {
		return 0;
	}
	return current.sa_handler == OnSignal;
}

int main(int argc, char **argv) {
	if (argc != 4) {
		fprintf(stderr, "usage: host <skein.duckdb_extension> <node port> <data directory>\n");
		return 2;
	}
	const char *extension = argv[1];
	const char *port = argv[2];
	const char *dir = argv[3];

	struct sigaction action;
	memset(&action, 0, sizeof(action));
	action.sa_handler = OnSignal;
	sigemptyset(&action.sa_mask);
	if (sigaction(SIGINT, &action, NULL) != 0 || sigaction(SIGTERM, &action, NULL) != 0) {
		perror("host: sigaction");
		return 1;
	}

	duckdb_config config;
	duckdb_database db;
	duckdb_connection connection;
	char *error = NULL;
	if (duckdb_create_config(&config) == DuckDBError ||
	    duckdb_set_config(config, "allow_unsigned_extensions", "true") == DuckDBError) {
		fprintf(stderr, "host: cannot configure the database\n");
		return 1;
	}
	if (duckdb_open_ext(NULL, &db, config, &error) == DuckDBError) {
		fprintf(stderr, "host: cannot open a database: %s\n", error ? error : "?");
		duckdb_free(error);
		duckdb_destroy_config(&config);
		return 1;
	}
	duckdb_destroy_config(&config);
	if (duckdb_connect(db, &connection) == DuckDBError) {
		fprintf(stderr, "host: cannot connect\n");
		duckdb_close(&db);
		return 1;
	}

	char sql[4096];
	int ok = 1;
	snprintf(sql, sizeof(sql), "LOAD '%s'", extension);
	ok = ok && Run(connection, sql);
	ok = ok && Run(connection, "SET GLOBAL skein_port = 0");
	snprintf(sql, sizeof(sql), "SET skein_cluster_nodes = '127.0.0.1:%s'", port);
	ok = ok && Run(connection, sql);
	ok = ok && Run(connection, "SELECT CASE WHEN reachable AND same_build THEN 1 ELSE error('the node is not usable: ' "
	                           "|| coalesce(error, 'another build')) END FROM skein_cluster_status()");
	snprintf(sql, sizeof(sql), "COPY (SELECT i FROM range(0, 1000) r(i)) TO '%s/host_a.parquet'", dir);
	ok = ok && Run(connection, sql);
	snprintf(sql, sizeof(sql), "COPY (SELECT i FROM range(1000, 2000) r(i)) TO '%s/host_b.parquet'", dir);
	ok = ok && Run(connection, sql);
	snprintf(sql, sizeof(sql),
	         "SELECT CASE WHEN count(*) = 2000 AND sum(i) = 1999000 THEN 1 ELSE error('wrong result') END "
	         "FROM read_parquet(['%s/host_a.parquet', '%s/host_b.parquet'])",
	         dir, dir);
	ok = ok && Run(connection, sql);
	ok = ok && Run(connection, "SELECT CASE WHEN count(*) = 1 THEN 1 ELSE error('the node ran no sub-query') END "
	                           "FROM skein_last_scans() WHERE node_id = 'host-node' AND error IS NULL");

	duckdb_disconnect(&connection);
	duckdb_close(&db);
	if (!ok) {
		return 1;
	}
	if (!HandlerIsOurs(SIGINT) || !HandlerIsOurs(SIGTERM)) {
		fprintf(stderr, "host: the extension replaced the handler of SIGINT or SIGTERM\n");
		return 1;
	}
	printf("ok: a query on another node from a host of the C API, its signal handlers kept\n");
	return 0;
}
