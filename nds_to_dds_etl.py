"""
ETL Pipeline: NDS to DDS (Data Marts)
=====================================
Chuyển đổi dữ liệu từ Normalized Data Store sang Data Marts
Focus: timesheet, project, project_allocation

Author: Master BI Team
Date: 2025-06-27
"""

import pandas as pd
import numpy as np
from sqlalchemy import create_engine, text
from datetime import datetime, timedelta
import logging
from typing import Dict, List, Tuple, Optional

# Import existing config
from config.db_config import NDS_DB, DDS_DB
from staging_to_nds.data_quality.enhanced_dq_framework import DataQualityFramework, DQ_RULES

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('logs/nds_to_dds_etl.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

class NDSToDDSETL:
    """
    ETL Pipeline từ NDS sang DDS
    Xử lý dimensional modeling, SCD Type 2, và fact table population
    """
    
    def __init__(self):
        self.nds_engine = create_engine(NDS_DB)
        self.dds_engine = create_engine(DDS_DB)
        self.dq_framework = DataQualityFramework()
        
    def run_full_etl(self) -> bool:
        """
        Chạy full ETL pipeline từ NDS sang DDS
        """
        try:
            logger.info("🚀 Starting NDS to DDS ETL Pipeline...")
            
            # Step 1: Load dimensions (SCD Type 2 handling)
            self.load_dimensions()
            
            # Step 2: Load fact tables (timesheet, project_allocation focus)
            self.load_fact_tables()
            
            # Step 3: Data Quality validation
            self.validate_dds_data_quality()
            
            # Step 4: Update metadata and statistics
            self.update_metadata()
            
            logger.info("✅ NDS to DDS ETL Pipeline completed successfully!")
            return True
            
        except Exception as e:
            logger.error(f"❌ ETL Pipeline failed: {str(e)}")
            raise
    
    def load_dimensions(self):
        """
        Load dimension tables with SCD Type 2 support
        """
        logger.info("📊 Loading Dimension Tables...")
        
        # 1. Employee Dimension (SCD Type 2)
        self.load_dim_employee_scd2()
        
        # 2. Project Dimension (SCD Type 2) 
        self.load_dim_project_scd2()
        
        # 3. Other dimensions (Type 1)
        self.load_dim_skill()
        self.load_dim_training_course()
        
        logger.info("✅ All dimensions loaded")
    
    def load_dim_employee_scd2(self):
        """
        Load Employee dimension with SCD Type 2
        Tracks historical changes in employee attributes
        """
        logger.info("👥 Loading dim_employee (SCD Type 2)...")
        
        # Extract current employee data from NDS
        nds_query = """
        SELECT 
            e.employee_id as EmployeeID_NK,
            e.full_name,
            b.bu_name,
            sl.staff_level_name, 
            tg.tech_group_name,
            e.role,
            e.Email,
            e.PhoneNumber,
            e.HireDate,
            e.TerminationDate,
            e.LastModifiedDate,
            e.CreateDate,
            e.IsActive
        FROM employee e
        LEFT JOIN bu b ON e.BUKey = b.BUKey
        LEFT JOIN staff_level sl ON e.StaffLevelKey = sl.StaffLevelKey  
        LEFT JOIN tech_group tg ON e.TechGroupKey = tg.TechGroupKey
        WHERE e.IsActive = 1
        """
        
        nds_employee_df = pd.read_sql(nds_query, self.nds_engine)
        
        # Get existing DDS employee records
        dds_query = """
        SELECT * FROM dim_employee 
        WHERE IsCurrent = 1
        """
        
        try:
            existing_dds_df = pd.read_sql(dds_query, self.dds_engine)
        except:
            existing_dds_df = pd.DataFrame()
        
        # Process SCD Type 2 logic
        self.process_employee_scd2(nds_employee_df, existing_dds_df)
        
        logger.info(f"✅ dim_employee loaded: {len(nds_employee_df)} records processed")
    
    def process_employee_scd2(self, nds_df: pd.DataFrame, existing_df: pd.DataFrame):
        """
        Process SCD Type 2 logic for employee dimension
        """
        current_time = datetime.now()
        
        with self.dds_engine.begin() as conn:
            for _, nds_row in nds_df.iterrows():
                employee_id = nds_row['EmployeeID_NK']
                
                # Find existing current record
                existing_current = existing_df[
                    (existing_df['EmployeeID_NK'] == employee_id) & 
                    (existing_df['IsCurrent'] == 1)
                ]
                
                if existing_current.empty:
                    # New employee - insert new record
                    self.insert_new_employee_record(conn, nds_row, current_time)
                else:
                    # Check for changes in SCD attributes
                    existing_record = existing_current.iloc[0]
                    
                    scd_attributes = ['full_name', 'bu_name', 'staff_level_name', 
                                    'tech_group_name', 'role', 'Email', 'PhoneNumber']
                    
                    has_changes = any(
                        str(nds_row.get(attr, '')) != str(existing_record.get(attr, ''))
                        for attr in scd_attributes
                    )
                    
                    if has_changes:
                        # Close existing record and insert new version
                        self.handle_employee_scd2_change(conn, existing_record, nds_row, current_time)
                    else:
                        # No changes - just update LastModifiedDate if needed
                        self.update_employee_last_modified(conn, existing_record['EmployeeDimKey'], current_time)
    
    def insert_new_employee_record(self, conn, nds_row, current_time):
        """Insert new employee record"""
        insert_sql = text("""
        INSERT INTO dim_employee (
            EmployeeID_NK, full_name, bu_name, staff_level_name, tech_group_name,
            role, Email, PhoneNumber, HireDate, TerminationDate,
            ValidFrom, ValidTo, IsCurrent, create_timestamp, update_timestamp, source_id
        ) VALUES (
            :employee_id, :full_name, :bu_name, :staff_level_name, :tech_group_name,
            :role, :email, :phone, :hire_date, :term_date,
            :valid_from, :valid_to, :is_current, :create_ts, :update_ts, :source_id
        )
        """)
        
        conn.execute(insert_sql, {
            'employee_id': nds_row['EmployeeID_NK'],
            'full_name': nds_row['full_name'],
            'bu_name': nds_row.get('bu_name'),
            'staff_level_name': nds_row.get('staff_level_name'), 
            'tech_group_name': nds_row.get('tech_group_name'),
            'role': nds_row.get('role'),
            'email': nds_row.get('Email'),
            'phone': nds_row.get('PhoneNumber'),
            'hire_date': nds_row.get('HireDate'),
            'term_date': nds_row.get('TerminationDate'),
            'valid_from': nds_row.get('LastModifiedDate', current_time),
            'valid_to': datetime(9999, 12, 31, 23, 59, 59),
            'is_current': 1,
            'create_ts': current_time,
            'update_ts': current_time,
            'source_id': 'NDS.employee'
        })
    
    def handle_employee_scd2_change(self, conn, existing_record, nds_row, current_time):
        """Handle SCD Type 2 change for employee"""
        # Close existing record
        update_sql = text("""
        UPDATE dim_employee 
        SET ValidTo = :valid_to, IsCurrent = 0, update_timestamp = :update_ts
        WHERE EmployeeDimKey = :dim_key
        """)
        
        conn.execute(update_sql, {
            'valid_to': current_time,
            'update_ts': current_time,
            'dim_key': existing_record['EmployeeDimKey']
        })
        
        # Insert new version
        self.insert_new_employee_record(conn, nds_row, current_time)
        
        logger.info(f"🔄 SCD Type 2 change processed for employee: {nds_row['EmployeeID_NK']}")
    
    def update_employee_last_modified(self, conn, dim_key, current_time):
        """Update LastModifiedDate for unchanged employee"""
        update_sql = text("""
        UPDATE dim_employee 
        SET update_timestamp = :update_ts
        WHERE EmployeeDimKey = :dim_key
        """)
        
        conn.execute(update_sql, {
            'update_ts': current_time,
            'dim_key': dim_key
        })
    
    def load_dim_project_scd2(self):
        """
        Load Project dimension with SCD Type 2
        Tracks project status changes, budget changes, etc.
        """
        logger.info("📋 Loading dim_project (SCD Type 2)...")
        
        # Extract projects from NDS
        nds_query = """
        SELECT 
            p.project_id as ProjectID_NK,
            p.project_name,
            p.description,
            p.start_date,
            p.end_date,
            p.status,
            p.budget,
            p.ProjectManagerEmployeeKey,
            emp.full_name as project_manager_name,
            p.priority,
            p.required_skills_text,
            p.LastModifiedDate,
            p.CreateDate
        FROM project p
        LEFT JOIN employee emp ON p.ProjectManagerEmployeeKey = emp.EmployeeKey
        WHERE p.project_id != 'UNASSIGNED_NDS'
        """
        
        nds_project_df = pd.read_sql(nds_query, self.nds_engine)
        
        # Get existing DDS project records
        try:
            existing_dds_df = pd.read_sql("SELECT * FROM dim_project WHERE IsCurrent = 1", self.dds_engine)
        except:
            existing_dds_df = pd.DataFrame()
        
        # Process SCD Type 2 for projects
        self.process_project_scd2(nds_project_df, existing_dds_df)
        
        logger.info(f"✅ dim_project loaded: {len(nds_project_df)} records processed")
    
    def process_project_scd2(self, nds_df: pd.DataFrame, existing_df: pd.DataFrame):
        """Process SCD Type 2 logic for project dimension"""
        current_time = datetime.now()
        
        with self.dds_engine.begin() as conn:
            for _, nds_row in nds_df.iterrows():
                project_id = nds_row['ProjectID_NK']
                
                # Find existing current record
                existing_current = existing_df[
                    (existing_df['ProjectID_NK'] == project_id) & 
                    (existing_df['IsCurrent'] == 1)
                ]
                
                if existing_current.empty:
                    # New project
                    self.insert_new_project_record(conn, nds_row, current_time)
                else:
                    # Check for SCD changes
                    existing_record = existing_current.iloc[0]
                    
                    scd_attributes = ['project_name', 'description', 'status', 'budget', 
                                    'priority', 'project_manager_name', 'end_date']
                    
                    has_changes = any(
                        str(nds_row.get(attr, '')) != str(existing_record.get(attr, ''))
                        for attr in scd_attributes
                    )
                    
                    if has_changes:
                        self.handle_project_scd2_change(conn, existing_record, nds_row, current_time)
                    else:
                        self.update_project_last_modified(conn, existing_record['ProjectDimKey'], current_time)
    
    def insert_new_project_record(self, conn, nds_row, current_time):
        """Insert new project record"""
        # Get ProjectManagerEmployeeDimKey
        pm_dim_key = None
        if nds_row.get('ProjectManagerEmployeeKey'):
            pm_query = text("""
            SELECT TOP 1 de.EmployeeDimKey 
            FROM dim_employee de 
            JOIN NdsEdwDB.dbo.employee nds_e ON de.EmployeeID_NK = nds_e.employee_id
            WHERE nds_e.EmployeeKey = :pm_key AND de.IsCurrent = 1
            """)
            result = conn.execute(pm_query, {'pm_key': nds_row['ProjectManagerEmployeeKey']})
            pm_result = result.fetchone()
            if pm_result:
                pm_dim_key = pm_result[0]
        
        insert_sql = text("""
        INSERT INTO dim_project (
            ProjectID_NK, project_name, description, start_date, end_date, status,
            budget, ProjectManagerEmployeeDimKey, project_manager_name, priority,
            required_skills_text, project_type, ValidFrom, ValidTo, IsCurrent,
            create_timestamp, update_timestamp, source_id
        ) VALUES (
            :project_id, :project_name, :description, :start_date, :end_date, :status,
            :budget, :pm_dim_key, :pm_name, :priority, :skills_text, :project_type,
            :valid_from, :valid_to, :is_current, :create_ts, :update_ts, :source_id
        )
        """)
        
        conn.execute(insert_sql, {
            'project_id': nds_row['ProjectID_NK'],
            'project_name': nds_row['project_name'],
            'description': nds_row.get('description'),
            'start_date': nds_row.get('start_date'),
            'end_date': nds_row.get('end_date'),
            'status': nds_row.get('status'),
            'budget': nds_row.get('budget'),
            'pm_dim_key': pm_dim_key,
            'pm_name': nds_row.get('project_manager_name'),
            'priority': nds_row.get('priority'),
            'skills_text': nds_row.get('required_skills_text'),
            'project_type': None,  # Can be enhanced later
            'valid_from': nds_row.get('LastModifiedDate', current_time),
            'valid_to': datetime(9999, 12, 31, 23, 59, 59),
            'is_current': 1,
            'create_ts': current_time,
            'update_ts': current_time,
            'source_id': 'NDS.project'
        })
    
    def handle_project_scd2_change(self, conn, existing_record, nds_row, current_time):
        """Handle SCD Type 2 change for project"""
        # Close existing record
        update_sql = text("""
        UPDATE dim_project 
        SET ValidTo = :valid_to, IsCurrent = 0, update_timestamp = :update_ts
        WHERE ProjectDimKey = :dim_key
        """)
        
        conn.execute(update_sql, {
            'valid_to': current_time,
            'update_ts': current_time,
            'dim_key': existing_record['ProjectDimKey']
        })
        
        # Insert new version
        self.insert_new_project_record(conn, nds_row, current_time)
        
        logger.info(f"🔄 SCD Type 2 change processed for project: {nds_row['ProjectID_NK']}")
    
    def update_project_last_modified(self, conn, dim_key, current_time):
        """Update LastModifiedDate for unchanged project"""
        update_sql = text("""
        UPDATE dim_project 
        SET update_timestamp = :update_ts
        WHERE ProjectDimKey = :dim_key
        """)
        
        conn.execute(update_sql, {
            'update_ts': current_time,
            'dim_key': dim_key
        })
    
    def load_dim_skill(self):
        """Load skill dimension (SCD Type 1)"""
        logger.info("🎯 Loading dim_skill...")
        
        query = """
        SELECT 
            s.skill_id as SkillID_NK,
            s.skill_name,
            s.skill_type
        FROM skill s
        """
        
        df = pd.read_sql(query, self.nds_engine)
        
        # Upsert logic
        with self.dds_engine.begin() as conn:
            for _, row in df.iterrows():
                upsert_sql = text("""
                MERGE dim_skill AS target
                USING (SELECT :skill_id as SkillID_NK, :skill_name as skill_name, :skill_type as skill_type) AS source
                ON target.SkillID_NK = source.SkillID_NK
                WHEN MATCHED THEN
                    UPDATE SET 
                        skill_name = source.skill_name,
                        skill_type = source.skill_type,
                        update_timestamp = GETUTCDATE()
                WHEN NOT MATCHED THEN
                    INSERT (SkillID_NK, skill_name, skill_type, create_timestamp, update_timestamp, source_id)
                    VALUES (source.SkillID_NK, source.skill_name, source.skill_type, GETUTCDATE(), GETUTCDATE(), 'NDS.skill');
                """)
                
                conn.execute(upsert_sql, {
                    'skill_id': row['SkillID_NK'],
                    'skill_name': row['skill_name'],
                    'skill_type': row.get('skill_type')
                })
        
        logger.info(f"✅ dim_skill loaded: {len(df)} records")
    
    def load_dim_training_course(self):
        """Load training course dimension"""
        logger.info("📚 Loading dim_training_course...")
        
        query = """
        SELECT 
            tc.course_id as CourseID_NK,
            tc.course_name,
            tc.instructor_name,
            tc.start_date,
            tc.end_date,
            tc.location,
            tc.mandatory,
            tc.description as course_description,
            s.skill_id as related_skill_id,
            s.skill_name as skill_name_related
        FROM training_course tc
        LEFT JOIN skill s ON tc.SkillKey = s.SkillKey
        """
        
        df = pd.read_sql(query, self.nds_engine)
        
        # Upsert logic with skill dimension key lookup
        with self.dds_engine.begin() as conn:
            for _, row in df.iterrows():
                # Get SkillDimKey if related skill exists
                skill_dim_key = None
                if row.get('related_skill_id'):
                    skill_query = text("SELECT SkillDimKey FROM dim_skill WHERE SkillID_NK = :skill_id")
                    skill_result = conn.execute(skill_query, {'skill_id': row['related_skill_id']})
                    skill_row = skill_result.fetchone()
                    if skill_row:
                        skill_dim_key = skill_row[0]
                
                upsert_sql = text("""
                MERGE dim_training_course AS target
                USING (SELECT :course_id as CourseID_NK) AS source
                ON target.CourseID_NK = source.CourseID_NK
                WHEN MATCHED THEN
                    UPDATE SET 
                        course_name = :course_name,
                        instructor_name = :instructor_name,
                        start_date = :start_date,
                        end_date = :end_date,
                        location = :location,
                        mandatory = :mandatory,
                        SkillDimKey = :skill_dim_key,
                        skill_name_related = :skill_name_related,
                        course_description = :course_description,
                        update_timestamp = GETUTCDATE()
                WHEN NOT MATCHED THEN
                    INSERT (CourseID_NK, course_name, instructor_name, start_date, end_date, 
                           location, mandatory, SkillDimKey, skill_name_related, course_description,
                           create_timestamp, update_timestamp, source_id)
                    VALUES (:course_id, :course_name, :instructor_name, :start_date, :end_date,
                           :location, :mandatory, :skill_dim_key, :skill_name_related, :course_description,
                           GETUTCDATE(), GETUTCDATE(), 'NDS.training_course');
                """)
                
                conn.execute(upsert_sql, {
                    'course_id': row['CourseID_NK'],
                    'course_name': row['course_name'],
                    'instructor_name': row.get('instructor_name'),
                    'start_date': row.get('start_date'),
                    'end_date': row.get('end_date'),
                    'location': row.get('location'),
                    'mandatory': row.get('mandatory'),
                    'skill_dim_key': skill_dim_key,
                    'skill_name_related': row.get('skill_name_related'),
                    'course_description': row.get('course_description')
                })
        
        logger.info(f"✅ dim_training_course loaded: {len(df)} records")
    
    def load_fact_tables(self):
        """Load all fact tables"""
        logger.info("📈 Loading Fact Tables...")
        
        # Key focus: timesheet, project_allocation related facts
        self.load_fact_employee_utilization()
        self.load_fact_employee_skill()
        self.load_fact_training_result()
        
        logger.info("✅ All fact tables loaded")
    
    def load_fact_employee_utilization(self):
        """
        Load fact_employee_utilization - Core table for timesheet and project allocation
        This is the heart of utilization analytics
        """
        logger.info("⏰ Loading fact_employee_utilization (Timesheet + Project Allocation)...")
        
        # Complex query joining timesheet with project_allocation
        query = """
        SELECT 
            e.employee_id,
            ts.work_date,
            ISNULL(p.project_id, 'UNASSIGNED_DDS') as project_id,
            ts.hours as actual_work_hours,
            CASE 
                WHEN pa.allocation_percent IS NOT NULL AND pa.planned_hours IS NOT NULL 
                     AND pa.start_date IS NOT NULL AND pa.end_date IS NOT NULL
                THEN CAST((pa.planned_hours / (DATEDIFF(day, pa.start_date, pa.end_date) + 1.0)) 
                         * (pa.allocation_percent / 100.0) AS DECIMAL(4,2))
                WHEN pa.allocation_percent IS NOT NULL 
                THEN CAST((pa.allocation_percent / 100.0) * 8.0 AS DECIMAL(4,2))
                ELSE NULL 
            END as daily_planned_hours,
            8.0 as daily_available_hours,
            ts.billed_rate,
            ts.std_cost,
            ts.total_revenue,
            ts.total_cost,
            pa.allocation_percent,
            pa.status as allocation_status
        FROM timesheet ts
        JOIN employee e ON ts.EmployeeKey = e.EmployeeKey
        LEFT JOIN project p ON ts.ProjectKey = p.ProjectKey
        LEFT JOIN project_allocation pa ON ts.EmployeeKey = pa.EmployeeKey 
            AND ts.ProjectKey = pa.ProjectKey
            AND ts.work_date >= pa.start_date 
            AND (pa.end_date IS NULL OR ts.work_date <= pa.end_date)
        WHERE e.IsActive = 1
        """
        
        nds_data = pd.read_sql(query, self.nds_engine)
        
        if nds_data.empty:
            logger.warning("⚠️ No timesheet data found in NDS")
            return
        
        # Data Quality check
        dq_rules = {
            'required_fields': ['employee_id', 'work_date', 'actual_work_hours'],
            'validation_rules': {
                'actual_work_hours': {'min_value': 0, 'max_value': 24},
                'daily_planned_hours': {'min_value': 0, 'max_value': 24},
                'allocation_percent': {'min_value': 0, 'max_value': 200}
            }
        }
        
        dq_result = self.dq_framework.run_complete_dq_check(nds_data, 'fact_employee_utilization_source', dq_rules)
        
        if dq_result['overall_score'] < 80:
            logger.warning(f"⚠️ Data quality score low: {dq_result['overall_score']}/100")
            print(self.dq_framework.generate_dq_report(dq_result))
        
        # Load to DDS with dimension key lookups
        with self.dds_engine.begin() as conn:
            # Clear existing data for today (incremental load approach)
            today = datetime.now().date()
            delete_sql = text("""
            DELETE FROM fact_employee_utilization 
            WHERE DateKey >= :today_key
            """)
            
            today_key = int(today.strftime('%Y%m%d'))
            conn.execute(delete_sql, {'today_key': today_key})
            
            for _, row in nds_data.iterrows():
                # Lookup dimension keys
                employee_dim_key = self.get_employee_dim_key(conn, row['employee_id'], row['work_date'])
                project_dim_key = self.get_project_dim_key(conn, row['project_id'], row['work_date'])
                date_key = int(pd.to_datetime(row['work_date']).strftime('%Y%m%d'))
                
                if employee_dim_key and project_dim_key:
                    insert_sql = text("""
                    INSERT INTO fact_employee_utilization (
                        EmployeeDimKey, DateKey, ProjectDimKey,
                        actual_work_hours, daily_planned_hours, daily_available_hours,
                        billed_rate, std_cost, total_revenue, total_cost,
                        allocation_percent, allocation_status, 
                        create_timestamp, source_id
                    ) VALUES (
                        :emp_key, :date_key, :proj_key,
                        :actual_hours, :planned_hours, :available_hours,
                        :billed_rate, :std_cost, :total_revenue, :total_cost,
                        :allocation_pct, :allocation_status,
                        GETUTCDATE(), 'NDS.timesheet_project_allocation'
                    )
                    """)
                    
                    conn.execute(insert_sql, {
                        'emp_key': employee_dim_key,
                        'date_key': date_key,
                        'proj_key': project_dim_key,
                        'actual_hours': row['actual_work_hours'],
                        'planned_hours': row.get('daily_planned_hours'),
                        'available_hours': row['daily_available_hours'],
                        'billed_rate': row.get('billed_rate'),
                        'std_cost': row.get('std_cost'),
                        'total_revenue': row.get('total_revenue'),
                        'total_cost': row.get('total_cost'),
                        'allocation_pct': row.get('allocation_percent'),
                        'allocation_status': row.get('allocation_status')
                    })
        
        logger.info(f"✅ fact_employee_utilization loaded: {len(nds_data)} records")
    
    def get_employee_dim_key(self, conn, employee_id: str, as_of_date) -> Optional[int]:
        """Get EmployeeDimKey for SCD Type 2 lookup"""
        query = text("""
        SELECT EmployeeDimKey 
        FROM dim_employee 
        WHERE EmployeeID_NK = :emp_id 
          AND :as_of_date >= ValidFrom 
          AND :as_of_date < ValidTo
        """)
        
        result = conn.execute(query, {
            'emp_id': employee_id,
            'as_of_date': as_of_date
        })
        
        row = result.fetchone()
        return row[0] if row else None
    
    def get_project_dim_key(self, conn, project_id: str, as_of_date) -> Optional[int]:
        """Get ProjectDimKey for SCD Type 2 lookup"""
        query = text("""
        SELECT ProjectDimKey 
        FROM dim_project 
        WHERE ProjectID_NK = :proj_id 
          AND :as_of_date >= ValidFrom 
          AND :as_of_date < ValidTo
        """)
        
        result = conn.execute(query, {
            'proj_id': project_id,
            'as_of_date': as_of_date
        })
        
        row = result.fetchone()
        return row[0] if row else None
    
    def load_fact_employee_skill(self):
        """Load employee skill assessments fact table"""
        logger.info("🎯 Loading fact_employee_skill...")
        
        # Query employee skills with requirements comparison
        query = """
        SELECT 
            e.employee_id,
            s.skill_id,
            es.SkillLevelID as employee_skill_level_id,
            slsr.RequiredSkillLevelID as required_skill_level_id,
            sl.staff_level_name,
            es.LastModifiedDate as assessment_date,
            CASE 
                WHEN es.SkillLevelID >= ISNULL(slsr.RequiredSkillLevelID, 0) THEN 1 
                ELSE 0 
            END as is_skill_compliant
        FROM employee_skill es
        JOIN employee e ON es.EmployeeKey = e.EmployeeKey
        JOIN skill s ON es.SkillKey = s.SkillKey
        LEFT JOIN staff_level_skill_requirements slsr ON e.StaffLevelKey = slsr.StaffLevelKey 
            AND es.SkillKey = slsr.SkillKey
        LEFT JOIN staff_level sl ON e.StaffLevelKey = sl.StaffLevelKey
        WHERE e.IsActive = 1
        """
        
        df = pd.read_sql(query, self.nds_engine)
        
        if df.empty:
            logger.warning("⚠️ No employee skill data found")
            return
        
        # Load to fact table
        with self.dds_engine.begin() as conn:
            # Clear existing data
            conn.execute(text("DELETE FROM fact_employee_skill"))
            
            for _, row in df.iterrows():
                # Get dimension keys
                employee_dim_key = self.get_employee_dim_key(conn, row['employee_id'], row['assessment_date'])
                skill_dim_key = self.get_skill_dim_key(conn, row['skill_id'])
                assessment_date_key = int(pd.to_datetime(row['assessment_date']).strftime('%Y%m%d'))
                
                # Get skill level dimension keys
                emp_skill_level_key = self.get_skill_level_key(conn, row.get('employee_skill_level_id'))
                req_skill_level_key = self.get_skill_level_key(conn, row.get('required_skill_level_id'))
                
                if employee_dim_key and skill_dim_key:
                    insert_sql = text("""
                    INSERT INTO fact_employee_skill (
                        EmployeeDimKey, SkillDimKey, AssessmentDateKey,
                        EmployeeSkillLevelKey, RequiredSkillLevelKey,
                        is_skill_compliant, StaffLevelName_AtAssessment,
                        create_timestamp, source_id
                    ) VALUES (
                        :emp_key, :skill_key, :date_key,
                        :emp_skill_level_key, :req_skill_level_key,
                        :is_compliant, :staff_level_name,
                        GETUTCDATE(), 'NDS.employee_skill_requirements'
                    )
                    """)
                    
                    conn.execute(insert_sql, {
                        'emp_key': employee_dim_key,
                        'skill_key': skill_dim_key,
                        'date_key': assessment_date_key,
                        'emp_skill_level_key': emp_skill_level_key,
                        'req_skill_level_key': req_skill_level_key,
                        'is_compliant': row['is_skill_compliant'],
                        'staff_level_name': row.get('staff_level_name')
                    })
        
        logger.info(f"✅ fact_employee_skill loaded: {len(df)} records")
    
    def get_skill_dim_key(self, conn, skill_id: str) -> Optional[int]:
        """Get SkillDimKey"""
        query = text("SELECT SkillDimKey FROM dim_skill WHERE SkillID_NK = :skill_id")
        result = conn.execute(query, {'skill_id': skill_id})
        row = result.fetchone()
        return row[0] if row else None
    
    def get_skill_level_key(self, conn, skill_level_id: Optional[int]) -> Optional[int]:
        """Get SkillLevelKey from Dim_SkillLevel"""
        if skill_level_id is None:
            return None
            
        query = text("SELECT SkillLevelKey FROM Dim_SkillLevel WHERE SkillLevelID_NK = :skill_level_id")
        result = conn.execute(query, {'skill_level_id': skill_level_id})
        row = result.fetchone()
        return row[0] if row else None
    
    def load_fact_training_result(self):
        """Load training results fact table"""
        logger.info("📚 Loading fact_training_result...")
        
        query = """
        SELECT 
            e.employee_id,
            tc.course_id,
            te.enroll_date,
            tr.CompletionDate as result_date,
            tr.result,
            tr.score,
            tr.attendance_status,
            tr.test_taken,
            tc.mandatory as mandatory_course_flag,
            te.enroll_date as training_enrollment_date,
            tr.CompletionDate as training_completion_date
        FROM training_result tr
        JOIN training_enrollment te ON tr.TrainingEnrollmentKey = te.TrainingEnrollmentKey
        JOIN employee e ON te.EmployeeKey = e.EmployeeKey
        JOIN training_course tc ON te.TrainingCourseKey = tc.TrainingCourseKey
        WHERE e.IsActive = 1
        """
        
        df = pd.read_sql(query, self.nds_engine)
        
        if df.empty:
            logger.warning("⚠️ No training result data found")
            return
        
        # Load to fact table
        with self.dds_engine.begin() as conn:
            # Clear existing data
            conn.execute(text("DELETE FROM fact_training_result"))
            
            for _, row in df.iterrows():
                # Get dimension keys
                employee_dim_key = self.get_employee_dim_key(conn, row['employee_id'], row['enroll_date'])
                training_course_dim_key = self.get_training_course_dim_key(conn, row['course_id'])
                enroll_date_key = int(pd.to_datetime(row['enroll_date']).strftime('%Y%m%d'))
                result_date_key = None
                if pd.notna(row['result_date']):
                    result_date_key = int(pd.to_datetime(row['result_date']).strftime('%Y%m%d'))
                
                if employee_dim_key and training_course_dim_key:
                    insert_sql = text("""
                    INSERT INTO fact_training_result (
                        EmployeeDimKey, TrainingCourseDimKey, EnrollDateKey, ResultDateKey,
                        result, score, attendance_status, test_taken, mandatory_course_flag,
                        training_enrollment_date, training_completion_date,
                        create_timestamp, source_id
                    ) VALUES (
                        :emp_key, :course_key, :enroll_date_key, :result_date_key,
                        :result, :score, :attendance_status, :test_taken, :mandatory_flag,
                        :enroll_date, :completion_date,
                        GETUTCDATE(), 'NDS.training_result_enrollment'
                    )
                    """)
                    
                    conn.execute(insert_sql, {
                        'emp_key': employee_dim_key,
                        'course_key': training_course_dim_key,
                        'enroll_date_key': enroll_date_key,
                        'result_date_key': result_date_key,
                        'result': row.get('result'),
                        'score': row.get('score'),
                        'attendance_status': row.get('attendance_status'),
                        'test_taken': row.get('test_taken'),
                        'mandatory_flag': row.get('mandatory_course_flag'),
                        'enroll_date': row['training_enrollment_date'],
                        'completion_date': row.get('training_completion_date')
                    })
        
        logger.info(f"✅ fact_training_result loaded: {len(df)} records")
        
    def get_training_course_dim_key(self, conn, course_id: str) -> Optional[int]:
        """Get TrainingCourseDimKey"""
        query = text("SELECT TrainingCourseDimKey FROM dim_training_course WHERE CourseID_NK = :course_id")
        result = conn.execute(query, {'course_id': course_id})
        row = result.fetchone()
        return row[0] if row else None
    
    def validate_dds_data_quality(self):
        """Validate data quality in DDS"""
        logger.info("🔍 Validating DDS Data Quality...")
        
        # Check key metrics
        with self.dds_engine.connect() as conn:
            # Dimension counts
            dim_counts = {}
            dim_tables = ['dim_employee', 'dim_project', 'dim_skill', 'dim_training_course']
            
            for table in dim_tables:
                result = conn.execute(text(f"SELECT COUNT(*) FROM {table}"))
                dim_counts[table] = result.scalar()
            
            # Fact counts  
            fact_counts = {}
            fact_tables = ['fact_employee_utilization', 'fact_employee_skill', 'fact_training_result']
            
            for table in fact_tables:
                result = conn.execute(text(f"SELECT COUNT(*) FROM {table}"))
                fact_counts[table] = result.scalar()
            
            logger.info("📊 DDS Table Counts:")
            for table, count in {**dim_counts, **fact_counts}.items():
                logger.info(f"  {table}: {count:,} records")
            
            # Data quality checks
            self.run_dds_integrity_checks(conn)
    
    def run_dds_integrity_checks(self, conn):
        """Run integrity checks on DDS"""
        logger.info("🔍 Running DDS integrity checks...")
        
        checks = [
            ("Orphaned fact_employee_utilization records", """
                SELECT COUNT(*) FROM fact_employee_utilization f
                WHERE NOT EXISTS (SELECT 1 FROM dim_employee d WHERE d.EmployeeDimKey = f.EmployeeDimKey)
            """),
            ("Orphaned fact_employee_skill records", """
                SELECT COUNT(*) FROM fact_employee_skill f  
                WHERE NOT EXISTS (SELECT 1 FROM dim_employee d WHERE d.EmployeeDimKey = f.EmployeeDimKey)
            """),
            ("SCD Type 2 overlapping records", """
                SELECT COUNT(*) FROM dim_employee d1
                JOIN dim_employee d2 ON d1.EmployeeID_NK = d2.EmployeeID_NK 
                    AND d1.EmployeeDimKey != d2.EmployeeDimKey
                WHERE d1.ValidFrom < d2.ValidTo AND d2.ValidFrom < d1.ValidTo
            """),
            ("Multiple current records per employee", """
                SELECT COUNT(*) FROM (
                    SELECT EmployeeID_NK FROM dim_employee 
                    WHERE IsCurrent = 1 
                    GROUP BY EmployeeID_NK 
                    HAVING COUNT(*) > 1
                ) x
            """)
        ]
        
        for check_name, query in checks:
            result = conn.execute(text(query))
            count = result.scalar()
            
            if count > 0:
                logger.warning(f"⚠️ {check_name}: {count} issues found")
            else:
                logger.info(f"✅ {check_name}: No issues")
    
    def update_metadata(self):
        """Update ETL metadata and statistics"""
        logger.info("📝 Updating metadata...")
        
        current_time = datetime.now()
        
        # Log ETL run metadata
        metadata = {
            'etl_run_timestamp': current_time,
            'source_system': 'NDS',
            'target_system': 'DDS', 
            'etl_type': 'full_load',
            'status': 'completed'
        }
        
        logger.info(f"📊 ETL Metadata: {metadata}")
        
        # Update table statistics (if needed)
        with self.dds_engine.connect() as conn:
            conn.execute(text("UPDATE STATISTICS dim_employee"))
            conn.execute(text("UPDATE STATISTICS dim_project"))
            conn.execute(text("UPDATE STATISTICS fact_employee_utilization"))
            
        logger.info("✅ Metadata updated")


def main():
    """Main ETL execution function"""
    try:
        etl = NDSToDDSETL()
        success = etl.run_full_etl()
        
        if success:
            print("\n🎉 NDS to DDS ETL Pipeline completed successfully!")
            print("📊 Data is now ready for BI analytics and reporting")
        else:
            print("\n❌ ETL Pipeline failed - check logs for details")
            
    except Exception as e:
        logger.error(f"💥 Critical ETL error: {str(e)}")
        raise


if __name__ == '__main__':
    main()
