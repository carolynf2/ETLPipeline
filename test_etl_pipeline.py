import pandas as pd
import json
import os
from datetime import datetime, timedelta
import random
from sql_etl_pipeline import SQLETLPipeline, ETLTransformations, ETLValidations

def create_test_datasets():
    """Create test datasets in various formats"""
    
    # Create customers CSV
    customers_data = []
    for i in range(100):
        customers_data.append({
            'customer_id': f'CUST_{i+1:04d}',
            'first_name': random.choice(['John', 'Jane', 'Bob', 'Alice', 'Charlie', 'Diana']),
            'last_name': random.choice(['Smith', 'Johnson', 'Brown', 'Davis', 'Wilson', 'Miller']),
            'email': f'customer{i+1}@email.com',
            'phone': f'555-{random.randint(1000, 9999)}',
            'registration_date': (datetime.now() - timedelta(days=random.randint(1, 365))).strftime('%Y-%m-%d'),
            'city': random.choice(['New York', 'Los Angeles', 'Chicago', 'Houston', 'Phoenix']),
            'status': random.choice(['active', 'inactive', 'pending'])
        })
    
    customers_df = pd.DataFrame(customers_data)
    customers_df.to_csv('customers.csv', index=False)
    
    # Create products JSON
    products_data = []
    categories = ['Electronics', 'Clothing', 'Books', 'Home', 'Sports']
    for i in range(50):
        products_data.append({
            'product_id': f'PROD_{i+1:04d}',
            'product_name': f'Product {i+1}',
            'category': random.choice(categories),
            'price': round(random.uniform(10, 500), 2),
            'cost': round(random.uniform(5, 250), 2),
            'supplier': f'Supplier {random.randint(1, 10)}',
            'in_stock': random.randint(0, 100),
            'weight_kg': round(random.uniform(0.1, 10), 2)
        })
    
    with open('products.json', 'w') as f:
        json.dump(products_data, f, indent=2)
    
    # Create orders Excel
    orders_data = []
    for i in range(200):
        customer_id = f'CUST_{random.randint(1, 100):04d}'
        product_id = f'PROD_{random.randint(1, 50):04d}'
        quantity = random.randint(1, 5)
        order_date = datetime.now() - timedelta(days=random.randint(1, 180))
        
        orders_data.append({
            'order_id': f'ORD_{i+1:06d}',
            'customer_id': customer_id,
            'product_id': product_id,
            'quantity': quantity,
            'order_date': order_date.strftime('%Y-%m-%d'),
            'order_time': order_date.strftime('%H:%M:%S'),
            'status': random.choice(['pending', 'processing', 'shipped', 'delivered', 'cancelled']),
            'shipping_address': f'{random.randint(100, 9999)} Main St',
            'notes': random.choice(['Express delivery', 'Standard shipping', '', 'Gift wrap', ''])
        })
    
    orders_df = pd.DataFrame(orders_data)
    orders_df.to_excel('orders.xlsx', index=False)
    
    print("Test datasets created:")
    print("- customers.csv (100 records)")
    print("- products.json (50 records)")
    print("- orders.xlsx (200 records)")

def setup_etl_pipeline():
    """Setup and configure the ETL pipeline"""
    
    # Initialize pipeline
    pipeline = SQLETLPipeline(db_path="etl_test.db", log_level="INFO")
    
    # Configure data sources
    pipeline.add_extraction_source('customers', {
        'type': 'csv',
        'path': 'customers.csv',
        'target_table': 'dim_customers',
        'params': {},
        'load_params': {'if_exists': 'replace'}
    })
    
    pipeline.add_extraction_source('products', {
        'type': 'json',
        'path': 'products.json',
        'target_table': 'dim_products',
        'params': {},
        'load_params': {'if_exists': 'replace'}
    })
    
    pipeline.add_extraction_source('orders', {
        'type': 'excel',
        'path': 'orders.xlsx',
        'target_table': 'fact_orders',
        'params': {},
        'load_params': {'if_exists': 'replace'}
    })
    
    # Add transformations
    def transform_customers(df):
        # Clean and standardize customer data
        df = ETLTransformations.clean_text_columns(df)
        df = ETLTransformations.normalize_dates(df, ['registration_date'])
        df['full_name'] = df['first_name'] + ' ' + df['last_name']
        df['email'] = df['email'].str.lower()
        df = ETLTransformations.add_audit_columns(df)
        return df
    
    def transform_products(df):
        # Add calculated fields for products
        df = ETLTransformations.clean_text_columns(df)
        df['profit_margin'] = ((df['price'] - df['cost']) / df['price'] * 100).round(2)
        df['stock_status'] = df['in_stock'].apply(lambda x: 'In Stock' if x > 10 else 'Low Stock' if x > 0 else 'Out of Stock')
        df = ETLTransformations.add_audit_columns(df)
        return df
    
    def transform_orders(df):
        # Combine date and time, add calculated fields
        df = ETLTransformations.clean_text_columns(df)
        df['order_datetime'] = pd.to_datetime(df['order_date'] + ' ' + df['order_time'])
        df['order_month'] = df['order_datetime'].dt.to_period('M').astype(str)
        df['order_quarter'] = df['order_datetime'].dt.to_period('Q').astype(str)
        df = ETLTransformations.remove_duplicates(df, subset=['order_id'])
        df = ETLTransformations.add_audit_columns(df)
        return df
    
    pipeline.add_transformation('dim_customers', transform_customers)
    pipeline.add_transformation('dim_products', transform_products)
    pipeline.add_transformation('fact_orders', transform_orders)
    
    # Add validation rules
    pipeline.add_validation_rule('dim_customers', 'required_columns', 
                                ETLValidations.check_required_columns(['customer_id', 'email']))
    pipeline.add_validation_rule('dim_customers', 'no_null_ids', 
                                ETLValidations.check_no_nulls(['customer_id']))
    pipeline.add_validation_rule('dim_customers', 'min_rows', 
                                ETLValidations.check_min_rows(50))
    
    pipeline.add_validation_rule('dim_products', 'required_columns', 
                                ETLValidations.check_required_columns(['product_id', 'price']))
    pipeline.add_validation_rule('dim_products', 'data_types', 
                                ETLValidations.check_data_types({'price': 'float', 'in_stock': 'int'}))
    
    pipeline.add_validation_rule('fact_orders', 'required_columns', 
                                ETLValidations.check_required_columns(['order_id', 'customer_id', 'product_id']))
    pipeline.add_validation_rule('fact_orders', 'no_null_orders', 
                                ETLValidations.check_no_nulls(['order_id', 'customer_id']))
    
    return pipeline

def test_etl_pipeline():
    """Test the complete ETL pipeline"""
    
    print("ETL Pipeline Test")
    print("=" * 50)
    
    # Create test data
    print("\n1. Creating test datasets...")
    create_test_datasets()
    
    # Setup pipeline
    print("\n2. Setting up ETL pipeline...")
    pipeline = setup_etl_pipeline()
    
    # Run the pipeline
    print("\n3. Running ETL pipeline...")
    result = pipeline.run_pipeline('test_data_pipeline')
    
    print(f"\nPipeline Results:")
    print(f"Status: {result['status']}")
    print(f"Duration: {result['duration_seconds']:.2f} seconds")
    print(f"Total records processed: {result['total_records']}")
    print(f"Total errors: {result['total_errors']}")
    
    print(f"\nSource Results:")
    for source, details in result['source_results'].items():
        print(f"  {source}: {details['records_processed']} records")
        if 'validation_errors' in details and details['validation_errors']:
            print(f"    Validation errors: {details['validation_errors']}")
    
    # Test data quality report
    print("\n4. Generating data quality report...")
    quality_report = pipeline.create_data_quality_report()
    
    for table, metrics in quality_report.items():
        if 'error' not in metrics:
            print(f"\n{table}:")
            print(f"  Rows: {metrics['total_rows']}")
            print(f"  Columns: {metrics['total_columns']}")
            print(f"  Null percentage: {metrics['null_percentage']}%")
            print(f"  Duplicate rows: {metrics['duplicate_rows']}")
    
    # Test SQL queries
    print("\n5. Testing SQL queries...")
    
    # Customer summary
    customer_summary = pipeline.execute_sql("""
        SELECT status, COUNT(*) as count, 
               AVG(CASE WHEN status = 'active' THEN 1 ELSE 0 END) as active_rate
        FROM dim_customers 
        GROUP BY status
    """)
    print("\nCustomer Status Summary:")
    print(customer_summary.to_string(index=False))
    
    # Product analysis
    product_analysis = pipeline.execute_sql("""
        SELECT category, 
               COUNT(*) as product_count,
               AVG(price) as avg_price,
               AVG(profit_margin) as avg_margin
        FROM dim_products 
        GROUP BY category 
        ORDER BY avg_price DESC
    """)
    print("\nProduct Analysis by Category:")
    print(product_analysis.to_string(index=False))
    
    # Order trends
    order_trends = pipeline.execute_sql("""
        SELECT order_month, 
               COUNT(*) as order_count,
               COUNT(DISTINCT customer_id) as unique_customers
        FROM fact_orders 
        GROUP BY order_month 
        ORDER BY order_month DESC
        LIMIT 6
    """)
    print("\nOrder Trends (Last 6 months):")
    print(order_trends.to_string(index=False))
    
    # Test joins
    print("\n6. Testing data relationships...")
    join_analysis = pipeline.execute_sql("""
        SELECT 
            c.city,
            COUNT(o.order_id) as total_orders,
            COUNT(DISTINCT o.customer_id) as active_customers,
            AVG(p.price * o.quantity) as avg_order_value
        FROM fact_orders o
        JOIN dim_customers c ON o.customer_id = c.customer_id
        JOIN dim_products p ON o.product_id = p.product_id
        GROUP BY c.city
        ORDER BY total_orders DESC
    """)
    print("\nSales by City:")
    print(join_analysis.to_string(index=False))
    
    # Test data export
    print("\n7. Testing data export...")
    pipeline.export_data('dim_customers', 'exported_customers.csv', 'csv')
    pipeline.export_data('dim_products', 'exported_products.json', 'json')
    print("Data exported successfully")
    
    # Check run history
    print("\n8. ETL Run History:")
    run_history = pipeline.get_run_history()
    print(run_history.to_string(index=False))
    
    # Table information
    print("\n9. Database Table Information:")
    table_info = pipeline.get_table_info()
    for table, info in table_info.items():
        print(f"\n{table}:")
        print(f"  Rows: {info['row_count']}")
        print(f"  Columns: {len(info['columns'])}")
        for col in info['columns'][:5]:  # Show first 5 columns
            print(f"    {col['name']} ({col['type']})")
    
    # Test incremental load
    print("\n10. Testing incremental data load...")
    
    # Create new orders data
    new_orders_data = []
    for i in range(201, 221):  # 20 new orders
        customer_id = f'CUST_{random.randint(1, 100):04d}'
        product_id = f'PROD_{random.randint(1, 50):04d}'
        quantity = random.randint(1, 3)
        order_date = datetime.now()
        
        new_orders_data.append({
            'order_id': f'ORD_{i:06d}',
            'customer_id': customer_id,
            'product_id': product_id,
            'quantity': quantity,
            'order_date': order_date.strftime('%Y-%m-%d'),
            'order_time': order_date.strftime('%H:%M:%S'),
            'status': 'pending',
            'shipping_address': f'{random.randint(100, 9999)} Oak St',
            'notes': 'New order'
        })
    
    new_orders_df = pd.DataFrame(new_orders_data)
    new_orders_df.to_csv('new_orders.csv', index=False)
    
    # Add incremental source
    pipeline.add_extraction_source('new_orders', {
        'type': 'csv',
        'path': 'new_orders.csv',
        'target_table': 'fact_orders',
        'params': {},
        'load_params': {'if_exists': 'append'}  # Append instead of replace
    })
    
    # Run incremental load
    incremental_result = pipeline.run_pipeline('incremental_orders', sources=['new_orders'])
    print(f"Incremental load result: {incremental_result['total_records']} new records")
    
    # Verify total count
    final_count = pipeline.execute_sql("SELECT COUNT(*) as total FROM fact_orders")
    print(f"Total orders after incremental load: {final_count['total'].iloc[0]}")
    
    # Cleanup
    print("\n11. Cleanup test...")
    cleanup_count = pipeline.cleanup_old_runs(days=0)  # Remove all runs for testing
    print(f"Cleaned up {cleanup_count} old runs")
    
    pipeline.close()
    
    print("\n" + "=" * 50)
    print("ETL PIPELINE TEST COMPLETED SUCCESSFULLY!")
    
    print("\nFiles created:")
    print("- etl_test.db (SQLite database with processed data)")
    print("- etl_pipeline.log (Pipeline execution log)")
    print("- customers.csv, products.json, orders.xlsx (Source data)")
    print("- new_orders.csv (Incremental data)")
    print("- exported_customers.csv, exported_products.json (Exported data)")
    
    print("\nDatabase tables created:")
    print("- dim_customers (Customer dimension)")
    print("- dim_products (Product dimension)")
    print("- fact_orders (Orders fact table)")
    print("- etl_runs (Pipeline run metadata)")
    print("- etl_logs (Pipeline execution logs)")

if __name__ == "__main__":
    test_etl_pipeline()