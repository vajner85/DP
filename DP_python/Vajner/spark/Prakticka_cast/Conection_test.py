from SSH_connection import *
from pyspark.sql.types import *

open_ssh_tunnel()
mysql_connect()
df = run_query("SELECT * FROM ublox_test4")
df.head()
mysql_disconnect()
close_ssh_tunnel()

print(df)
df.to_excel(r'E:\skola\DP\DP\Outputs_write\Output_mysql.xlsx', sheet_name='Sheet1', na_rep="")