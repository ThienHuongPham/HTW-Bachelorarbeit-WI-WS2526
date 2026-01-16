from pathlib import Path
from pyspark.sql.types import *
import subprocess

WEB_SALES_COLS = [
    'ws_sold_date_sk', 'ws_sold_time_sk', 'ws_ship_date_sk', 'ws_item_sk',
    'ws_bill_customer_sk', 'ws_bill_cdemo_sk', 'ws_bill_hdemo_sk', 'ws_bill_addr_sk',
    'ws_ship_customer_sk', 'ws_ship_cdemo_sk', 'ws_ship_hdemo_sk', 'ws_ship_addr_sk', 
    'ws_web_page_sk', 'ws_web_site_sk', 'ws_ship_mode_sk', 'ws_warehouse_sk',
    'ws_promo_sk', 'ws_order_number', 'ws_quantity', 'ws_wholesale_cost',
    'ws_list_price', 'ws_sales_price', 'ws_ext_discount_amt', 'ws_ext_sales_price',
    'ws_ext_wholesale_cost', 'ws_ext_list_price', 'ws_ext_tax', 'ws_coupon_amt',
    'ws_ext_ship_cost', 'ws_net_paid', 'ws_net_paid_inc_tax', 'ws_net_paid_inc_ship',
    'ws_net_paid_inc_ship_tax', 'ws_net_profit'
]

ITEM_COLS = [
    "i_item_sk", "i_item_id", "i_rec_start_date", "i_rec_end_date",
    "i_item_desc", "i_current_price", "i_wholesale_cost", "i_brand_id",
    "i_brand", "i_class_id", "i_class", "i_category_id", "i_category",
    "i_manufact_id", "i_manufact", "i_size", "i_formulation", "i_color",
    "i_units", "i_container", "i_manager_id", "i_product_name"
]

WEB_SALES_SCHEMA = StructType([
    StructField("ws_sold_date_sk", IntegerType(), True),
    StructField("ws_sold_time_sk", IntegerType(), True),
    StructField("ws_ship_date_sk", IntegerType(), True),
    StructField("ws_item_sk", IntegerType(), False),
    StructField("ws_bill_customer_sk", IntegerType(), True),
    StructField("ws_bill_cdemo_sk", IntegerType(), True),
    StructField("ws_bill_hdemo_sk", IntegerType(), True),
    StructField("ws_bill_addr_sk", IntegerType(), True),
    StructField("ws_ship_customer_sk", IntegerType(), True),
    StructField("ws_ship_cdemo_sk", IntegerType(), True),
    StructField("ws_ship_hdemo_sk", IntegerType(), True),
    StructField("ws_ship_addr_sk", IntegerType(), True),
    StructField("ws_web_page_sk", IntegerType(), True),
    StructField("ws_web_site_sk", IntegerType(), True),
    StructField("ws_ship_mode_sk", IntegerType(), True),
    StructField("ws_warehouse_sk", IntegerType(), True),
    StructField("ws_promo_sk", IntegerType(), True),
    StructField("ws_order_number", IntegerType(), False),
    StructField("ws_quantity", IntegerType(), True),
    StructField("ws_wholesale_cost", DecimalType(7,2), True),
    StructField("ws_list_price", DecimalType(7,2), True),
    StructField("ws_sales_price", DecimalType(7,2), True),
    StructField("ws_ext_discount_amt", DecimalType(7,2), True),
    StructField("ws_ext_sales_price", DecimalType(7,2), True),
    StructField("ws_ext_wholesale_cost", DecimalType(7,2), True),
    StructField("ws_ext_list_price", DecimalType(7,2), True),
    StructField("ws_ext_tax", DecimalType(7,2), True),
    StructField("ws_coupon_amt", DecimalType(7,2), True),
    StructField("ws_ext_ship_cost", DecimalType(7,2), True),
    StructField("ws_net_paid", DecimalType(7,2), True),
    StructField("ws_net_paid_inc_tax", DecimalType(7,2), True),
    StructField("ws_net_paid_inc_ship", DecimalType(7,2), True),
    StructField("ws_net_paid_inc_ship_tax", DecimalType(7,2), True),
    StructField("ws_net_profit", DecimalType(7,2), True)
])

def generate_tpcds_data(
    table: str, 
    scale: int,
    tools_dir: Path = Path("tpcds/tpcds-kit/tools"), 
    output_dir: Path = Path("data/raw")
):
    """
    Executes the TPC-DS dsdgen binary to generate raw data.
    """
    abs_tools_dir = tools_dir.resolve()
    abs_output_dir = output_dir.resolve()

    if not abs_tools_dir.exists():
        raise FileNotFoundError(f"TPC-DS tools directory not found: {abs_tools_dir}")
    if not abs_tools_dir.joinpath("dsdgen").exists():
        raise FileNotFoundError(f"Could not find './dsdgen' executable at: {abs_tools_dir.joinpath('dsdgen')}")
    
    # Ensure output directory exists
    abs_output_dir.mkdir(parents=True, exist_ok=True)

    # Construct the Command List
    cmd = [
        "./dsdgen",
        "-table", table,
        "-scale", str(scale),
        "-force",           
        "-terminate", "n",
        "-dir", str(abs_output_dir)
    ]

    print(f"--- Generating TPC-DS Data: {table} (Scale {scale}) ---")
    print(f"    Using tools dir: {abs_tools_dir}")
    print(f"    Outputting to: {abs_output_dir}")

    try:
        subprocess.run(
            cmd,
            cwd=str(abs_tools_dir),  
            check=True, 
            text=True
        )
        print("   [OK] Data generation successful.")
    except subprocess.CalledProcessError as e:
        print(f"   [ERROR] dsdgen failed! Error: {e}")
        raise