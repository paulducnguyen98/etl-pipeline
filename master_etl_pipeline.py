"""
Master ETL Pipeline: End-to-End Data Processing
==============================================
Staging -> NDS -> DDS (Complete Pipeline)

Bao gồm:
1. Staging to NDS ETL
2. Complete NDS data loading
3. NDS to DDS ETL
4. Data quality validation
5. BI-ready data marts

Author: Master BI Team
Date: 2025-06-27
"""

import sys
import logging
from datetime import datetime

# Import các ETL modules
from main_etl import main as run_staging_to_nds
from complete_nds_loader import CompleteNDSLoader
from nds_to_dds_etl import NDSToDDSETL

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('logs/master_etl_pipeline.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

class MasterETLPipeline:
    """
    Master ETL Pipeline orchestrator
    Điều phối toàn bộ quá trình ETL từ Staging -> NDS -> DDS
    """
    
    def __init__(self):
        self.start_time = datetime.now()
        
    def run_complete_pipeline(self, skip_staging_to_nds=False):
        """
        Chạy toàn bộ ETL pipeline
        
        Args:
            skip_staging_to_nds (bool): Bỏ qua bước Staging to NDS nếu đã có dữ liệu
        """
        try:
            logger.info("🚀 Starting Master ETL Pipeline...")
            logger.info(f"📅 Pipeline start time: {self.start_time}")
            
            # Phase 1: Staging to NDS ETL
            if not skip_staging_to_nds:
                logger.info("\n" + "="*60)
                logger.info("📥 PHASE 1: STAGING TO NDS ETL")
                logger.info("="*60)
                self.run_staging_to_nds_etl()
            else:
                logger.info("⏭️ Skipping Staging to NDS ETL (skip_staging_to_nds=True)")
            
            # Phase 2: Complete NDS Data Loading
            logger.info("\n" + "="*60)
            logger.info("📋 PHASE 2: COMPLETE NDS DATA LOADING")
            logger.info("="*60)
            self.run_complete_nds_loading()
            
            # Phase 3: NDS to DDS ETL
            logger.info("\n" + "="*60)
            logger.info("📊 PHASE 3: NDS TO DDS ETL")
            logger.info("="*60)
            self.run_nds_to_dds_etl()
            
            # Phase 4: Final validation and reporting
            logger.info("\n" + "="*60)
            logger.info("✅ PHASE 4: FINAL VALIDATION & REPORTING")
            logger.info("="*60)
            self.generate_final_report()
            
            end_time = datetime.now()
            duration = end_time - self.start_time
            
            logger.info(f"\n🎉 MASTER ETL PIPELINE COMPLETED SUCCESSFULLY!")
            logger.info(f"📅 End time: {end_time}")
            logger.info(f"⏱️ Total duration: {duration}")
            logger.info(f"📊 BI Data Marts are now ready for analytics!")
            
            return True
            
        except Exception as e:
            logger.error(f"💥 Master ETL Pipeline failed: {str(e)}")
            raise
    
    def run_staging_to_nds_etl(self):
        """Phase 1: Run Staging to NDS ETL"""
        try:
            logger.info("🔄 Running Staging to NDS ETL...")
            run_staging_to_nds()
            logger.info("✅ Staging to NDS ETL completed")
            
        except Exception as e:
            logger.error(f"❌ Staging to NDS ETL failed: {str(e)}")
            raise
    
    def run_complete_nds_loading(self):
        """Phase 2: Load complete NDS data"""
        try:
            logger.info("📋 Loading complete NDS data (timesheet, project, allocations)...")
            
            loader = CompleteNDSLoader()
            
            # Check current NDS status
            logger.info("📊 Current NDS status:")
            loader.check_data_status()
            
            # Load missing data
            loader.load_missing_nds_data()
            
            # Final status check
            logger.info("📊 Final NDS status after loading:")
            loader.check_data_status()
            
            logger.info("✅ Complete NDS data loading finished")
            
        except Exception as e:
            logger.error(f"❌ Complete NDS loading failed: {str(e)}")
            raise
    
    def run_nds_to_dds_etl(self):
        """Phase 3: Run NDS to DDS ETL"""
        try:
            logger.info("📊 Running NDS to DDS ETL...")
            
            # Check if DDS database exists
            self.check_dds_database()
            
            # Run ETL
            etl = NDSToDDSETL()
            success = etl.run_full_etl()
            
            if success:
                logger.info("✅ NDS to DDS ETL completed successfully")
            else:
                raise Exception("NDS to DDS ETL returned failure status")
                
        except Exception as e:
            logger.error(f"❌ NDS to DDS ETL failed: {str(e)}")
            raise
    
    def check_dds_database(self):
        """Check if DDS database exists and is accessible"""
        try:
            from sqlalchemy import create_engine, text
            from config.db_config import DDS_DB
            
            engine = create_engine(DDS_DB)
            with engine.connect() as conn:
                result = conn.execute(text("SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES"))
                table_count = result.scalar()
                logger.info(f"📊 DDS database accessible with {table_count} tables")
                
        except Exception as e:
            logger.error(f"❌ DDS database check failed: {str(e)}")
            logger.info("💡 Please ensure DDS database is created using DdsDB-adv.sql script")
            raise
    
    def generate_final_report(self):
        """Generate final pipeline report"""
        try:
            logger.info("📈 Generating final pipeline report...")
            
            from sqlalchemy import create_engine, text
            from config.db_config import STAGING_DB, NDS_DB, DDS_DB
            
            report = {
                'pipeline_start_time': self.start_time,
                'pipeline_end_time': datetime.now(),
                'staging_tables': {},
                'nds_tables': {},
                'dds_tables': {}
            }
            
            # Get table counts from each database
            databases = [
                ('Staging', STAGING_DB),
                ('NDS', NDS_DB),
                ('DDS', DDS_DB)
            ]
            
            for db_name, db_conn_str in databases:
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
                        
                        db_report = {}
                        total_records = 0
                        
                        for table in tables:
                            table_name = table[0]
                            try:
                                count_result = conn.execute(text(f"SELECT COUNT(*) FROM {table_name}"))
                                count = count_result.scalar()
                                db_report[table_name] = count
                                total_records += count
                            except:
                                db_report[table_name] = 'Error'
                        
                        report[f'{db_name.lower()}_tables'] = db_report
                        report[f'{db_name.lower()}_total_records'] = total_records
                        
                except Exception as e:
                    logger.warning(f"⚠️ Could not generate report for {db_name}: {str(e)}")
            
            # Print final report
            self.print_final_report(report)
            
            # Save report to file
            self.save_report_to_file(report)
            
        except Exception as e:
            logger.warning(f"⚠️ Could not generate final report: {str(e)}")
    
    def print_final_report(self, report):
        """Print formatted final report"""
        print("\n" + "="*80)
        print("📊 MASTER ETL PIPELINE - FINAL REPORT")
        print("="*80)
        
        duration = report['pipeline_end_time'] - report['pipeline_start_time']
        
        print(f"🚀 Pipeline Start: {report['pipeline_start_time']}")
        print(f"🏁 Pipeline End: {report['pipeline_end_time']}")
        print(f"⏱️ Total Duration: {duration}")
        print()
        
        # Database summaries
        databases = ['staging', 'nds', 'dds']
        db_labels = ['STAGING DATABASE', 'NDS DATABASE (EDW)', 'DDS DATABASE (DATA MARTS)']
        
        for i, db in enumerate(databases):
            tables_key = f'{db}_tables'
            total_key = f'{db}_total_records'
            
            if tables_key in report:
                print(f"📊 {db_labels[i]}:")
                print("-" * 50)
                
                for table, count in report[tables_key].items():
                    if isinstance(count, int):
                        print(f"  {table:<30} {count:>10,} records")
                    else:
                        print(f"  {table:<30} {count:>10}")
                
                if total_key in report:
                    print(f"  {'TOTAL':<30} {report[total_key]:>10,} records")
                print()
        
        print("🎉 ETL PIPELINE COMPLETED SUCCESSFULLY!")
        print("📊 BI Data Marts are ready for analytics and reporting")
        print("="*80)
    
    def save_report_to_file(self, report):
        """Save report to JSON file"""
        try:
            import json
            from datetime import datetime
            
            # Convert datetime objects to strings for JSON serialization
            json_report = report.copy()
            json_report['pipeline_start_time'] = report['pipeline_start_time'].isoformat()
            json_report['pipeline_end_time'] = report['pipeline_end_time'].isoformat()
            
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"logs/master_etl_report_{timestamp}.json"
            
            with open(filename, 'w', encoding='utf-8') as f:
                json.dump(json_report, f, indent=2, ensure_ascii=False)
            
            logger.info(f"📄 Final report saved to: {filename}")
            
        except Exception as e:
            logger.warning(f"⚠️ Could not save report to file: {str(e)}")


def main():
    """Main execution function"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Master ETL Pipeline')
    parser.add_argument('--skip-staging', action='store_true', 
                       help='Skip Staging to NDS ETL (use if NDS already has data)')
    parser.add_argument('--phase', choices=['1', '2', '3', 'all'], default='all',
                       help='Run specific phase: 1=Staging->NDS, 2=Complete NDS, 3=NDS->DDS, all=Complete pipeline')
    
    args = parser.parse_args()
    
    try:
        pipeline = MasterETLPipeline()
        
        if args.phase == '1':
            logger.info("🎯 Running Phase 1 only: Staging to NDS ETL")
            pipeline.run_staging_to_nds_etl()
        elif args.phase == '2':
            logger.info("🎯 Running Phase 2 only: Complete NDS Loading")
            pipeline.run_complete_nds_loading()
        elif args.phase == '3':
            logger.info("🎯 Running Phase 3 only: NDS to DDS ETL")
            pipeline.run_nds_to_dds_etl()
        else:
            logger.info("🎯 Running complete ETL pipeline")
            pipeline.run_complete_pipeline(skip_staging_to_nds=args.skip_staging)
        
    except KeyboardInterrupt:
        logger.info("⏹️ Pipeline interrupted by user")
        sys.exit(1)
    except Exception as e:
        logger.error(f"💥 Pipeline failed: {str(e)}")
        sys.exit(1)


if __name__ == '__main__':
    main()
