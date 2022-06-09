import pandas as pd
import pymysql
import logging
import sshtunnel
from sshtunnel import SSHTunnelForwarder

ssh_host = ''
ssh_username = ''
ssh_password = ''
database_username = ''
database_password = ''
database_name = ''
localhost = ''

# Configure your credentials
def set_credentials(ssh_host_: str, ssh_username_: str, ssh_password_: str, database_username_: str,
                database_password_: str, database_name_: str):
    """ Insert connection details
        Sets ssh and database username, name and password
    """
    global ssh_host; global ssh_username; global ssh_password; global database_username; global database_password; global database_name; global localhost
    ssh_host = ssh_host_
    ssh_username = ssh_username_
    ssh_password = ssh_password_
    database_username = database_username_
    database_password = database_password_
    database_name = database_name_
    localhost = '127.0.0.1'

# Open an SSH tunnel
def open_ssh_tunnel(verbose=False):
    """Open an SSH tunnel and connect using a username and password.

    :param verbose: Set to True to show logging
    :return tunnel: Global SSH tunnel connection
    """

    if verbose:
        sshtunnel.DEFAULT_LOGLEVEL = logging.DEBUG

    global tunnel
    tunnel = SSHTunnelForwarder(
        (ssh_host, 22),
        ssh_username=ssh_username,
        ssh_password=ssh_password,
        remote_bind_address=('127.0.0.1', 3306)
    )

    tunnel.start()


# Connect to MySQL via the SSH tunnel

def mysql_connect():
    """Connect to a MySQL server using the SSH tunnel connection

    :return connection: Global MySQL database connection
    """

    global connection

    connection = pymysql.connect(
        host='127.0.0.1',
        user=database_username,
        passwd=database_password,
        db=database_name,
        port=tunnel.local_bind_port
    )


# Run your SQL query
def run_query(sql):
    """Runs a given SQL query via the global database connection.

    :param sql: MySQL query
    :return: Pandas dataframe containing results
    """

    return pd.read_sql_query(sql, connection)


# Disconnect and close the tunnel
def mysql_disconnect():
    """Closes the MySQL database connection.
    """

    connection.close()


def close_ssh_tunnel():
    """Closes the SSH tunnel connection.
    """

    tunnel.close


"""
School server connection credentials
ssh_host = '173.249.9.41'
ssh_username = 'edasmon'
ssh_password = 'Laborato5'
database_username = 'edasmon'
database_password = 'edas2016'
database_name = 'EDASMON'
localhost = '127.0.0.1'
"""