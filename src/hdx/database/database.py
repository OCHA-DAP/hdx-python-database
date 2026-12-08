"""Database utilities"""

import logging
from datetime import UTC, datetime
from types import TracebackType
from typing import Any, Self

from sqlalchemy import Engine, TableClause, create_engine, insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.automap import automap_base
from sqlalchemy.orm import DeclarativeBase, Session
from sqlalchemy.pool import NullPool
from sqlalchemy.sql.ddl import CreateSchema, DropSchema

from .dburi import get_connection_uri
from .no_timezone import Base as NoTZBase
from .postgresql import restore_from_pgfile, wait_for_postgresql
from .views import view
from .with_timezone import Base as TZBase

logger = logging.getLogger(__name__)

ARROW_CHUNK_SIZE = 20_000


class DatabaseError(Exception):
    pass


def do_nothing_fn():
    return None


class Database:
    """Database helper class to handle ssh tunnels, waiting for PostgreSQL to
    be up etc. Can be used in a with statement returning a Database object that
    if reflect is True will have a variable reflected_classes containing the
    reflected classes. Either an SQLAlchemy engine, database uri or various
    database parameters must be supplied.

    db_has_tz which defaults to False indicates whether database datetime
    columns have timezones. If not, conversion occurs between Python datetimes
    with timezones to timezoneless database columns (but not when using
    reflection). If table_base is supplied, db_has_tz is ignored.

    The database can be restored from a given pg_restore file supplied in the
    parameter pg_restore_file.

    There is an option to wipe and create an empty schema in the database by
    setting recreate_schema to True and setting a schema_name ("public" is the
    default).

    If a prepare function is supplied in prepare_fn, it will be executed before
    Base.metadata.create_all and the results of it returned in instance variable
    prepare_results.

    Args:
        engine (Optional[Engine]): SQLAlchemy engine to use.
        db_uri (Optional[str]): Connection URI.
        database (Optional[str]): Database name
        host (Optional[str]): Host where database is located
        port (Union[int, str, None]): Database port
        username (Optional[str]): Username to log into database
        password (Optional[str]): Password to log into database
        dialect (str): Database dialect. Defaults to "postgresql".
        driver (Optional[str]): Database driver. Defaults to None (psycopg if postgresql or None)
        db_has_tz (bool): True if db datetime columns have timezone. Defaults to False.
        table_base (Optional[Type[DeclarativeBase]]): Override table base. Defaults to None.
        reflect (bool): Whether to reflect existing tables. Defaults to False.
        **kwargs: See below
        pg_restore_file (Path | str): Restore database from pg_restore file
        pg_timeout (int): Seconds to wait for PostgreSQL. Defaults to None (wait forever).
        recreate_schema (bool): Whether to recreate schema
        schema_name (str): Database schema name. Defaults to "public".
        prepare_fn (Callable[[], None]]): Function to call before Base.metadata.create_all.
        ssh_host (str): SSH host (the server to connect to)
        ssh_port (int): SSH port. Defaults to 22.
        ssh_username (str): SSH username
        ssh_password (str): SSH password
        ssh_private_key: Location of SSH private key (instead of ssh_password)
        ssh_host_key (str): SSH server host key to verify against. Strongly recommended.
        For more advanced usage, see SSHTunnelForwarder documentation.

    """

    def __init__(
        self,
        engine: Engine | None = None,
        db_uri: str | None = None,
        database: str | None = None,
        host: str | None = None,
        port: int | str | None = None,
        username: str | None = None,
        password: str | None = None,
        dialect: str = "postgresql",
        driver: str | None = None,
        db_has_tz: bool = False,
        table_base: type[DeclarativeBase] | None = None,
        reflect: bool = False,
        **kwargs: Any,
    ) -> None:
        if port is not None:
            port = int(port)
        schema_name = None
        if len(kwargs) == 0:
            pg_restore_file = None
            pg_timeout = None
            recreate_schema = False
            prepare_fn = do_nothing_fn
        else:
            pg_restore_file = kwargs.pop("pg_restore_file", None)
            pg_timeout = kwargs.pop("pg_timeout", None)
            recreate_schema = kwargs.pop("recreate_schema", False)
            schema_name = kwargs.pop("schema", "public")
            prepare_fn = kwargs.pop("prepare_fn", do_nothing_fn)
        if len(kwargs) != 0:
            try:
                import sshtunnel
            except ImportError:
                # dependency missing, log an error
                logger.error(
                    "sshtunnel not found! Please install hdx-python-database[sshtunnel] to enable."
                )
                raise
            ssh_host = kwargs["ssh_host"]
            del kwargs["ssh_host"]
            if "ssh_host_key" not in kwargs:
                logger.warning(
                    "ssh_host_key not supplied: SSH server identity will not be verified."
                )
            ssh_port = kwargs.get("ssh_port")
            if ssh_port is not None:
                ssh_port = int(ssh_port)
                del kwargs["ssh_port"]
            else:
                ssh_port = 22
            self._server = sshtunnel.SSHTunnelForwarder(
                (ssh_host, ssh_port),
                remote_bind_address=(host, port),
                **kwargs,
            )
            self._server.start()
            host = self._server.local_bind_host
            port = self._server.local_bind_port
        else:
            self._server = None
        if not engine and not db_uri:
            db_uri = get_connection_uri(
                database,
                host,
                port,
                username,
                password,
                dialect=dialect,
                driver=driver,
            )
            if not db_uri:
                raise DatabaseError(
                    "No engine, database uri or connection parameters provided!"
                )
        if not engine and dialect == "postgresql":
            wait_for_postgresql(db_uri, pg_timeout)
        if pg_restore_file and db_uri:
            restore_from_pgfile(db_uri, pg_restore_file)
        if not table_base:
            if db_has_tz:
                table_base = TZBase
            else:
                table_base = NoTZBase
        if not engine:
            engine = create_engine(db_uri, poolclass=NullPool, echo=False)
        self._engine: Engine = engine
        if recreate_schema:
            self.recreate_schema(engine, schema_name)
        self._prepare_results = prepare_fn()
        self._session, self._base = self.create_session(
            engine,
            table_base=table_base,
            reflect=reflect,
        )
        if reflect:
            self._reflected_classes = self._base.classes
        else:
            self._reflected_classes = None

    def cleanup(self) -> None:
        """Cleanup SQLAlchemy.

        Returns:
            sqlalchemy.Engine: SQLAlchemy engine
        """
        self._session.close()
        self._engine.dispose()
        if self._server is not None:
            self._server.stop()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.cleanup()

    def drop_all(self) -> None:
        """Drop all tables.

        Returns:
            None
        """
        self._base.metadata.drop_all(self._engine)

    def get_engine(self) -> Engine:
        """Returns SQLAlchemy engine.

        Returns:
            sqlalchemy.Engine: SQLAlchemy engine
        """
        return self._engine

    def get_session(self) -> Session:
        """Returns SQLAlchemy session.

        Returns:
            sqlalchemy.orm.Session: SQLAlchemy session
        """
        return self._session

    def get_reflected_classes(self) -> Any:
        """Gets reflected classes.

        Returns:
            Any: Reflected classes
        """
        return self._reflected_classes

    def get_prepare_results(self) -> Any:
        """Returns results from prepare function.

        Returns:
            Any: Results from prepare function
        """
        return self._prepare_results

    def batch_populate(
        self,
        rows: list[dict],
        dbtable: type[DeclarativeBase],
        batch_size: int = 1000,
        free_rows: bool = False,
    ) -> None:
        """Batch populate database table. On DuckDB, if pyarrow is installed,
        rows are bulk loaded through Arrow (much faster); batch_size is then
        ignored in favour of ARROW_CHUNK_SIZE.

        Args:
            rows (List[Dict]): List of rows
            dbtable (Type[DeclarativeBase]): Database table
            batch_size (int): Batch size. Defaults to 1000.
            free_rows (bool): Set each row in rows to None once written to reduce memory use. Mutates rows. Defaults to False.

        Returns:
            None
        """
        if not rows:
            return
        if self._session.bind.dialect.name == "duckdb":
            try:
                import pyarrow
            except ImportError:
                logger.warning(
                    "pyarrow not found! Install hdx-python-database[duckdb] for faster DuckDB loading."
                )
            else:
                self._arrow_populate(pyarrow, rows, dbtable, free_rows)
                return
        for i in range(0, len(rows), batch_size):
            batch = rows[i : i + batch_size]
            self._session.execute(insert(dbtable.__table__), batch)
            if free_rows:
                rows[i : i + len(batch)] = [None] * len(batch)
        self._session.commit()

    def _arrow_populate(
        self,
        pa: Any,
        rows: list[dict],
        dbtable: type[DeclarativeBase],
        free_rows: bool,
    ) -> None:
        def quote(name: str) -> str:
            return '"' + name.replace('"', '""') + '"'

        table = dbtable.__table__
        tablename = quote(table.name)
        if table.schema:
            tablename = f"{quote(table.schema)}.{tablename}"
        cols = list(rows[0].keys())
        collist = ", ".join(quote(c) for c in cols)
        raw = self._session.connection().connection.driver_connection
        n = len(rows)
        for i in range(0, n, ARROW_CHUNK_SIZE):
            chunk = rows[i : i + ARROW_CHUNK_SIZE]
            arrays = {}
            for c in cols:
                values = [r[c] for r in chunk]
                arrays[c] = [
                    v.astimezone(UTC).replace(tzinfo=None)
                    if isinstance(v, datetime) and v.tzinfo
                    else v
                    for v in values
                ]
            arrow_table = pa.table(arrays)
            del arrays, chunk
            raw.register("_arrow_in", arrow_table)
            try:
                raw.execute(
                    f"INSERT INTO {tablename} ({collist}) SELECT {collist} FROM _arrow_in"
                )
            finally:
                raw.unregister("_arrow_in")
            del arrow_table
            if free_rows:
                rows[i : i + ARROW_CHUNK_SIZE] = [None] * min(ARROW_CHUNK_SIZE, n - i)
        self._session.commit()

    def release_connections(self) -> None:
        """Commit, then close the session and dispose of the engine so that
        the database connection is closed. Needed for DuckDB, which keeps
        written data in memory until the connection is closed. The session
        reconnects automatically on next use. Not allowed for in-memory
        SQLite or DuckDB databases as the data would be lost.

        Returns:
            None
        """
        url = self._engine.url
        if url.get_backend_name() in ("sqlite", "duckdb") and url.database in (
            None,
            "",
            ":memory:",
        ):
            raise DatabaseError("Cannot release connections of an in-memory database!")
        self._session.commit()
        self._session.close()
        self._engine.dispose()

    @staticmethod
    def create_session(
        engine: Engine | None = None,
        db_uri: str | None = None,
        table_base: type[DeclarativeBase] = NoTZBase,
        reflect: bool = False,
    ) -> tuple[Session, Any]:
        """Creates SQLAlchemy session given SQLAlchemy engine or database uri
        (one of which must be supplied). Tables must inherit from Base in
        hdx.utilities.database unless base is defined. If reflect is True,
        classes will be reflected from an existing database and the reflected
        classes will be returned. Note that type annotation maps don't work
        with reflection.

        Args:
            engine (Optional[Engine]): SQLAlchemy engine to use. Defaults to None (create from db_uri).
            db_uri (Optional[str]): Connection URI. Defaults to None (use engine).
            table_base (Type[DeclarativeBase]): Base database table class. Defaults to NoTZBase.
            reflect (bool): Whether to reflect existing tables. Defaults to False.

        Returns:
            Tuple[Session, Any]: (SQLAlchemy session, base)
        """
        if not engine:
            if db_uri is None:
                raise DatabaseError("No engine or database uri provided!")
            engine = create_engine(db_uri, poolclass=NullPool, echo=False)
        if reflect:
            Base = automap_base(declarative_base=table_base)
            Base.prepare(autoload_with=engine, reflection_options={"views": True})
            table_base = Base
        else:
            table_base.metadata.create_all(engine)
        return Session(engine), table_base

    @staticmethod
    def drop_schema(engine: Engine, schema_name: str = "public") -> bool:
        """Wipe schema in database using SQLAlchemy.

        Args:
            engine (Engine): SQLAlchemy engine to use.
            schema_name (str): Schema name. Defaults to "public".

        Returns:
            bool: True if all successful, False if not
        """
        # Wipe and create an empty schema
        try:
            with engine.connect() as connection:
                connection.execute(
                    DropSchema(schema_name, cascade=True, if_exists=True)
                )
                connection.commit()
                return True
        except SQLAlchemyError:
            return False

    @staticmethod
    def recreate_schema(engine: Engine, schema_name: str = "public") -> bool:
        """Wipe and create empty schema in database using SQLAlchemy.

        Args:
            engine (Engine): SQLAlchemy engine to use.
            schema_name (str): Schema name. Defaults to "public".

        Returns:
            bool: True if all successful, False if not
        """
        # Wipe and create an empty schema
        try:
            with engine.connect() as connection:
                connection.execute(
                    DropSchema(schema_name, cascade=True, if_exists=True)
                )
                connection.commit()
                connection.execute(CreateSchema(schema_name, if_not_exists=True))
                connection.commit()
                return True
        except SQLAlchemyError:
            return False

    @staticmethod
    def prepare_view(view_params: dict) -> TableClause:
        """Prepare SQLAlchemy view from dictionary with keys: name, metadata and
        selectable. Must be run before Base.metadata.create_all.

        Args:
            view_params (Dict): Dictionary with keys name, metadata, selectable

        Returns:
            TableClause: SQLAlchemy View
        """
        return view(**view_params)

    @classmethod
    def prepare_views(cls, view_params_list: list[dict]) -> list[TableClause]:
        """Prepare SQLAlchemy views from a list of dictionaries with keys: name,
        metadata and selectable. Must be run before Base.metadata.create_all.

        Args:
            view_params_list (List[Dict]): List of dictionaries with view parameters

        Returns:
            List[TableClause]: SQLAlchemy Views
        """
        results = []
        for view_params in view_params_list:
            results.append(cls.prepare_view(view_params))
        return results
