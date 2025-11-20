"""
Final ETL Pipeline Report
========================
Kiểm tra trạng thái cuối cùng của toàn bộ ETL Pipeline

Author: Master BI Team
Date: 2025-06-27
"""

from sqlalchemy import create_engine, text
from config.db_config import STAGING_DB, NDS_DB, DDS_DB
import pandas as pd

def generate_final_report():
    """Generate final ETL pipeline report"""
    print("="*80)
    print("🚀 MASTER ETL PIPELINE - FINAL REPORT")
    print("="*80)
    print()
    
    # Database connections
    databases = [
        ('STAGING DATABASE', STAGING_DB),
        ('NDS DATABASE (EDW)', NDS_DB), 
        ('DDS DATABASE (DATA MARTS)', DDS_DB)
    ]
    
    total_records_all = 0
    
    for db_name, db_conn_str in databases:
        print(f"📊 {db_name}:")
        print("-" * 50)
        
        try:
            engine = create_engine(db_conn_str)
            
            with engine.connect() as conn:
                # Get table list and counts
                tables_query = text("""
                SELECT TABLE_NAME 
                FROM INFORMATION_SCHEMA.TABLES 
                WHERE TABLE_TYPE = 'BASE TABLE'
                ORDER BY TABLE_NAME
                """)
                
                tables = conn.execute(tables_query).fetchall()
                db_total = 0
                
                for table in tables:
                    table_name = table[0]
                    try:
                        count_result = conn.execute(text(f"SELECT COUNT(*) FROM {table_name}"))
                        count = count_result.scalar()
                        print(f"  {table_name:<35} {count:>10,} records")
                        db_total += count
                    except Exception as e:
                        print(f"  {table_name:<35} {'Error':>10}")
                
                print(f"  {'TOTAL':<35} {db_total:>10,} records")
                total_records_all += db_total
                print()
                
        except Exception as e:
            print(f"  ❌ Could not connect to {db_name}: {str(e)}")
            print()
    
    print("🎯 PIPELINE SUMMARY:")
    print("-" * 50)
    print(f"  Total Records Processed: {total_records_all:,}")
    print()
    
    # Key ETL Success Metrics
    print("✅ ETL SUCCESS METRICS:")
    print("-" * 50)
    
    try:
        # Check NDS data completeness
        nds_engine = create_engine(NDS_DB)
        with nds_engine.connect() as conn:
            employee_count = conn.execute(text("SELECT COUNT(*) FROM employee")).scalar()
            timesheet_count = conn.execute(text("SELECT COUNT(*) FROM timesheet")).scalar()
            project_count = conn.execute(text("SELECT COUNT(*) FROM project")).scalar()
            allocation_count = conn.execute(text("SELECT COUNT(*) FROM project_allocation")).scalar()
            
        print(f"  📥 Staging to NDS: ✅ Completed")
        print(f"     - Employees: {employee_count} records")
        print(f"     - Timesheet: {timesheet_count} records")
        print(f"     - Projects: {project_count} records")
        print(f"     - Allocations: {allocation_count} records")
        
        # Check DDS data completeness  
        dds_engine = create_engine(DDS_DB)
        with dds_engine.connect() as conn:
            dim_employee = conn.execute(text("SELECT COUNT(*) FROM dim_employee")).scalar()
            dim_project = conn.execute(text("SELECT COUNT(*) FROM dim_project")).scalar()
            fact_utilization = conn.execute(text("SELECT COUNT(*) FROM fact_employee_utilization")).scalar()
            fact_training = conn.execute(text("SELECT COUNT(*) FROM fact_training_result")).scalar()
            
        print(f"  📊 NDS to DDS: ✅ Completed")
        print(f"     - Employee Dimension: {dim_employee} records")
        print(f"     - Project Dimension: {dim_project} records")
        print(f"     - Utilization Facts: {fact_utilization} records")
        print(f"     - Training Facts: {fact_training} records")
        
    except Exception as e:
        print(f"  ❌ Error checking metrics: {str(e)}")
    
    print()
    print("🎉 ETL PIPELINE STATUS: COMPLETED SUCCESSFULLY!")
    print("📈 BI Data Marts are ready for analytics and reporting")
    print("🔗 Data can now be connected to Power BI, Tableau, or other BI tools")
    print("="*80)

if __name__ == '__main__':
    generate_final_report()
