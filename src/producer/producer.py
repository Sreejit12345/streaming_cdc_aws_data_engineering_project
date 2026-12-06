# This is a lambda fucntion - it connects to a mysql database in a private subnet using master user creds
# The lambda is deployed in same subnet and vpc as the rds subnet. RDS SG has inbound access on Lmabda SG on port 3306.
# VPC endpoint to secret manager is created as well, to retrive secret from secret manager. ENI SG allows access to lambda SG on port 443.


import random
from faker import Faker
import logging,sys
import mysql.connector
import boto3
import os
import json



logger = logging.getLogger()
logger.setLevel("INFO")

def create_table_if_not_exists(dbname,table_name,cur):
    # creates table if not exists

    cur.execute(f"""
    CREATE TABLE IF NOT EXISTS {dbname}.{table_name} (
    order_id INT AUTO_INCREMENT PRIMARY KEY,
    customer_name VARCHAR(100),
    customer_email VARCHAR(150),
    product_name VARCHAR(100),
    quantity INT,
    unit_price DOUBLE,
    total_amount DOUBLE,
    payment_method VARCHAR(30),
    shipping_city VARCHAR(100),
    status VARCHAR(20),
    order_date DATE,
    create_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    update_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );    
    """)


def insert_row(dbname,table_name,cur,faker_obj):
    # Inserts a single row randomly

    customer_name=faker_obj.name()
    customer_email=faker_obj.email()
    product_name=faker_obj.catch_phrase()
    quantity=random.randint(1,100)
    unit_price=random.randrange(1,1000)
    total_amount= quantity*unit_price
    payment_method=random.choice(['CARD',"CASH","UPI"])
    shipping_city=faker_obj.city()
    status='PLACED'
    order_date=faker_obj.date()

    add_row = (f"""
                INSERT INTO {dbname}.{table_name} 
               (customer_name, customer_email, product_name, quantity,unit_price,total_amount,payment_method,shipping_city,status
               ,order_date) 
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
               """)

    data = (customer_name, customer_email, product_name, quantity, unit_price,total_amount,
                     payment_method,shipping_city,status,order_date)

    cur.execute(add_row, data)

    logging.info("Inserted row in database....")



def update_row(dbname,table_name,cur,faker_obj):
    # Updates a single row's single column randomly

    cur.execute(f"select * from {dbname}.{table_name};")
    myresult = cur.fetchall()

    if(len(myresult)==0):
        logging.info("No row present in table to update!")
        return

    row_to_be_updated=random.choice(myresult)

    logging.info(f"Row to be updated has order_id {row_to_be_updated[0]}")

    cols_to_update=['customer_name','customer_email','payment_method','shipping_city','status']

    col_to_be_updated=random.choice(cols_to_update)

    new_val=None

    if(col_to_be_updated=='customer_name'):
        new_val=faker_obj.name()
    elif(col_to_be_updated=='customer_email'):
        new_val=faker_obj.email()
    elif(col_to_be_updated=='payment_method'):
        new_val=random.choice(['CARD',"CASH","UPI"])
    elif(col_to_be_updated=='shipping_city'):
        new_val=faker_obj.city()
    elif(col_to_be_updated=='status'):
        new_val=random.choice(['CANCELLED','DELIVERED'])


    sql = f"UPDATE {dbname}.{table_name} SET {col_to_be_updated} = %s, update_ts = CURRENT_TIMESTAMP  WHERE order_id = %s"
    values = (new_val, row_to_be_updated[0])

  
    cur.execute(sql, values)

    logging.info("Updated row in database....")


def delete_row(dbname,table_name,cur,faker_obj):
    # Deletes a single row in table

    cur.execute(f"select * from {dbname}.{table_name};")
    myresult = cur.fetchall()

    if(len(myresult)==0):
        logging.info("No row present in table to delete!")
        return

    row_to_be_deleted=random.choice(myresult)

    sql = f"DELETE FROM {dbname}.{table_name} WHERE order_id = %s"

    value = (row_to_be_deleted[0],)

    cur.execute(sql, value)

    logging.info("Deleted row in database...")



def get_result(cur):
    # Just to get results in console.
    cur.execute("select * from ecommerce.orders;")
    myresult = cur.fetchall()
    for x in myresult:
        print(x)


def lambda_handler(event,context):
    #entry point for lambda

    logging.info(f"Lambda fucntion triggered by event {event}")

    DBNAME='ecommerce' # remeber this is already created via cloudformation.
    TABLE_NAME='orders'
    
    cnx=None

    sec_clinet=boto3.client('secretsmanager')

    user=os.environ.get('userName') # these are injected by cloudformation
    pwd=sec_clinet.get_secret_value(SecretId=os.environ.get('secretArn')).get('SecretString')  # these are injected by cloudformation
    host=os.environ.get('host') # these are injected by cloudformation

    sec_obj=json.loads(pwd)

    cnx = mysql.connector.connect(
                host=host,
                database="ecommerce",
                user=user,
                password=sec_obj['password'],
                autocommit=True
        )

    logging.info("Connected to database..")

    cur = cnx.cursor()
    f=Faker()


    create_table_if_not_exists(DBNAME,TABLE_NAME,cur)

    events=['insert','update','delete']

    x=0

    while(x<50):
        event_picked=random.choice(events)

        logging.info(f"Picked event,{event_picked}")

        if(event_picked=='insert'):
            insert_row(DBNAME,TABLE_NAME,cur,f)
        elif(event_picked=='update'):
            update_row(DBNAME,TABLE_NAME,cur,f)
        else:
            delete_row(DBNAME,TABLE_NAME,cur,f)

        x=x+1
    
    get_result(cur)

    cur.close()