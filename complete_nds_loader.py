"""
Complete NDS Data Loading Script
===============================
Load missing tables: timesheet, project, project_allocation
Cần thiết cho việc ETL sang DDS

Author: Master BI Team
Date: 2025-06-27
"""

import pandas as pd
from sqlalchemy import create_engine, text
from datetime import datetime, timedelta
import logging

from config.db_config import NDS_DB

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(message)s')
logger = logging.getLogger(__name__)

class CompleteNDSLoader:
    """
    Load missing NDS tables required for DDS ETL
    """
    
    def __init__(self):
        self.nds_engine = create_engine(NDS_DB)
    
    def load_missing_nds_data(self):
        """Load all missing NDS data"""
        logger.info("🔄 Starting to load missing NDS data...")
        
        try:
            # 1. Load projects
            self.load_projects()
            
            # 2. Load timesheet data
            self.load_timesheet()
            
            # 3. Load project allocations
            self.load_project_allocation()
            
            # 4. Load training courses
            self.load_training_courses()
            
            # 5. Load training enrollment and results
            self.load_training_data()
            
            logger.info("✅ All missing NDS data loaded successfully!")
            
        except Exception as e:
            logger.error(f"❌ Error loading NDS data: {str(e)}")
            raise
    
    def load_projects(self):
        """Load sample project data"""
        logger.info("📋 Loading project data...")
        
        with self.nds_engine.begin() as conn:
            # Check existing projects first
            existing_check = conn.execute(text("SELECT COUNT(*) FROM project"))
            existing_count = existing_check.scalar()
            
            if existing_count > 0:
                logger.info(f"⚠️ Projects already exist ({existing_count} records), skipping project load")
                return
        
        # Sample project data
        projects_data = [
            {
                'project_id': 'PRJ001',
                'project_name': 'ERP System Upgrade',
                'description': 'Nâng cấp hệ thống ERP cho toàn công ty',
                'start_date': '2025-01-01',
                'end_date': '2025-12-31',
                'status': 'Active',
                'budget': 500000.00,
                'priority': 'High',
                'required_skills_text': 'Java, SQL, System Analysis'
            },
            {
                'project_id': 'PRJ002', 
                'project_name': 'Customer Portal Development',
                'description': 'Phát triển portal khách hàng',
                'start_date': '2025-02-01',
                'end_date': '2025-08-31',
                'status': 'Active',
                'budget': 300000.00,
                'priority': 'Medium',
                'required_skills_text': 'React, Node.js, API Development'
            },
            {
                'project_id': 'PRJ003',
                'project_name': 'Data Warehouse Implementation', 
                'description': 'Triển khai Data Warehouse và BI',
                'start_date': '2025-03-01',
                'end_date': '2025-10-31',
                'status': 'Active',
                'budget': 800000.00,
                'priority': 'High',
                'required_skills_text': 'ETL, SQL Server, Power BI, Python'
            },
            {
                'project_id': 'PRJ004',
                'project_name': 'Mobile App Development',
                'description': 'Phát triển ứng dụng mobile',
                'start_date': '2025-04-01', 
                'end_date': '2025-11-30',
                'status': 'Planning',
                'budget': 250000.00,
                'priority': 'Medium',
                'required_skills_text': 'Flutter, Firebase, Mobile UI/UX'
            }
        ]
        
        with self.nds_engine.begin() as conn:
            for project in projects_data:
                # Get a random project manager
                pm_query = text("""
                SELECT TOP 1 EmployeeKey FROM employee 
                WHERE IsActive = 1 
                ORDER BY NEWID()
                """)
                pm_result = conn.execute(pm_query)
                pm_row = pm_result.fetchone()
                pm_key = pm_row[0] if pm_row else None
                
                # Insert project
                insert_sql = text("""
                INSERT INTO project (
                    project_id, project_name, description, start_date, end_date,
                    status, budget, ProjectManagerEmployeeKey, priority, required_skills_text,
                    CreateDate, LastModifiedDate
                ) VALUES (
                    :project_id, :project_name, :description, :start_date, :end_date,
                    :status, :budget, :pm_key, :priority, :skills_text,
                    GETDATE(), GETDATE()
                )
                """)
                
                conn.execute(insert_sql, {
                    'project_id': project['project_id'],
                    'project_name': project['project_name'],
                    'description': project['description'],
                    'start_date': project['start_date'],
                    'end_date': project['end_date'],
                    'status': project['status'],
                    'budget': project['budget'],
                    'pm_key': pm_key,
                    'priority': project['priority'],
                    'skills_text': project['required_skills_text']
                })
        
        logger.info(f"✅ Loaded {len(projects_data)} projects")
    
    def load_timesheet(self):
        """Generate timesheet data for employees"""
        logger.info("⏰ Loading timesheet data...")
        
        with self.nds_engine.begin() as conn:
            # Get all active employees and projects
            employees = pd.read_sql("SELECT EmployeeKey, employee_id FROM employee WHERE IsActive = 1", conn)
            projects = pd.read_sql("SELECT ProjectKey, project_id FROM project", conn)
            
            if employees.empty or projects.empty:
                logger.warning("⚠️ No employees or projects found for timesheet generation")
                return
            
            # Generate timesheet data for last 30 days
            end_date = datetime.now().date()
            start_date = end_date - timedelta(days=30)
            
            current_date = start_date
            timesheet_records = []
            
            while current_date <= end_date:
                # Skip weekends
                if current_date.weekday() < 5:  # Monday = 0, Friday = 4
                    for _, employee in employees.iterrows():
                        # Each employee works on 1-2 projects per day
                        project_assignments = projects.sample(n=min(2, len(projects)))
                        
                        for _, project in project_assignments.iterrows():
                            # Generate realistic work hours (2-8 hours per project)
                            import random
                            hours = round(random.uniform(2.0, 8.0), 2)
                            billed_rate = round(random.uniform(25.0, 80.0), 2)
                            
                            timesheet_record = {
                                'EmployeeKey': employee['EmployeeKey'],
                                'ProjectKey': project['ProjectKey'],
                                'work_date': current_date,
                                'hours': hours,
                                'billed_rate': billed_rate,
                                'std_cost': round(billed_rate * 0.7, 2),  # 70% of billed rate
                            }
                            
                            timesheet_records.append(timesheet_record)
                
                current_date += timedelta(days=1)
            
            # Insert timesheet records in batches
            batch_size = 100
            for i in range(0, len(timesheet_records), batch_size):
                batch = timesheet_records[i:i + batch_size]
                
                for record in batch:
                    insert_sql = text("""
                    INSERT INTO timesheet (
                        EmployeeKey, ProjectKey, work_date, hours, 
                        billed_rate, std_cost,
                        create_timestamp, update_timestamp
                    ) VALUES (
                        :EmployeeKey, :ProjectKey, :work_date, :hours,
                        :billed_rate, :std_cost,
                        GETDATE(), GETDATE()
                    )
                    """)
                    
                    conn.execute(insert_sql, record)
        
        logger.info(f"✅ Generated {len(timesheet_records)} timesheet records")
    
    def load_project_allocation(self):
        """Load project allocation data"""
        logger.info("📊 Loading project allocation data...")
        
        with self.nds_engine.begin() as conn:
            # Get employees and projects
            employees = pd.read_sql("SELECT EmployeeKey FROM employee WHERE IsActive = 1", conn)
            projects = pd.read_sql("SELECT ProjectKey FROM project", conn)
            
            allocation_records = []
            
            for _, employee in employees.iterrows():
                # Each employee allocated to 1-3 projects
                import random
                num_allocations = random.randint(1, min(3, len(projects)))
                allocated_projects = projects.sample(n=num_allocations)
                
                total_allocation = 0
                for i, (_, project) in enumerate(allocated_projects.iterrows()):
                    # Distribute allocation percentage
                    if i == len(allocated_projects) - 1:
                        # Last project gets remaining allocation
                        allocation_percent = min(100 - total_allocation, 60)
                    else:
                        allocation_percent = random.randint(20, 50)
                    
                    total_allocation += allocation_percent
                    
                    # Calculate planned hours based on allocation
                    planned_hours = round((allocation_percent / 100.0) * 40 * 4, 1)  # 4 weeks
                    
                    allocation_record = {
                        'EmployeeKey': int(employee['EmployeeKey']),
                        'ProjectKey': int(project['ProjectKey']),
                        'start_date': datetime.now().date() - timedelta(days=30),
                        'end_date': datetime.now().date() + timedelta(days=60),
                        'allocation_percent': allocation_percent,
                        'planned_hours': planned_hours,
                        'status': 'Active'
                    }
                    
                    allocation_records.append(allocation_record)
                    
                    if total_allocation >= 100:
                        break
            
            # Insert allocation records
            for record in allocation_records:
                insert_sql = text("""
                INSERT INTO project_allocation (
                    EmployeeKey, ProjectKey, start_date, end_date,
                    allocation_percent, planned_hours, status,
                    CreateDate, LastModifiedDate
                ) VALUES (
                    :EmployeeKey, :ProjectKey, :start_date, :end_date,
                    :allocation_percent, :planned_hours, :status,
                    GETDATE(), GETDATE()
                )
                """)
                
                conn.execute(insert_sql, record)
        
        logger.info(f"✅ Generated {len(allocation_records)} project allocation records")
    
    def load_training_courses(self):
        """Load training course data"""
        logger.info("📚 Loading training courses...")
        
        # Sample training courses
        courses_data = [
            {
                'course_id': 'TRN001',
                'course_name': 'Advanced Java Programming',
                'instructor_name': 'Nguyễn Văn Hùng',
                'start_date': '2025-01-15',
                'end_date': '2025-01-19',
                'location': 'Training Room A',
                'mandatory': 0,
                'description': 'Khóa học Java nâng cao',
                'skill_id': 'SK_JAVA'
            },
            {
                'course_id': 'TRN002',
                'course_name': 'SQL Server Advanced',
                'instructor_name': 'Trần Thị Lan',
                'start_date': '2025-02-10',
                'end_date': '2025-02-12',
                'location': 'Training Room B',
                'mandatory': 1,
                'description': 'Khóa học SQL Server nâng cao',
                'skill_id': 'SK_SQL'
            },
            {
                'course_id': 'TRN003',
                'course_name': 'React Frontend Development',
                'instructor_name': 'Lê Minh Tuấn',
                'start_date': '2025-03-05',
                'end_date': '2025-03-09',
                'location': 'Online',
                'mandatory': 0,
                'description': 'Phát triển Frontend với React',
                'skill_id': 'SK_REACT'
            }
        ]
        
        with self.nds_engine.begin() as conn:
            for course in courses_data:
                # Get SkillKey for the course
                skill_query = text("SELECT SkillKey FROM skill WHERE skill_id = :skill_id")
                skill_result = conn.execute(skill_query, {'skill_id': course['skill_id']})
                skill_row = skill_result.fetchone()
                skill_key = skill_row[0] if skill_row else None
                
                insert_sql = text("""
                INSERT INTO training_course (
                    course_id, course_name, instructor_name, start_date, end_date,
                    location, mandatory, description, SkillKey,
                    CreateDate, LastModifiedDate
                ) VALUES (
                    :course_id, :course_name, :instructor_name, :start_date, :end_date,
                    :location, :mandatory, :description, :skill_key,
                    GETDATE(), GETDATE()
                )
                """)
                
                conn.execute(insert_sql, {
                    'course_id': course['course_id'],
                    'course_name': course['course_name'],
                    'instructor_name': course['instructor_name'],
                    'start_date': course['start_date'],
                    'end_date': course['end_date'],
                    'location': course['location'],
                    'mandatory': course['mandatory'],
                    'description': course['description'],
                    'skill_key': skill_key
                })
        
        logger.info(f"✅ Loaded {len(courses_data)} training courses")
    
    def load_training_data(self):
        """Load training enrollment and result data"""
        logger.info("🎓 Loading training enrollment and results...")
        
        with self.nds_engine.begin() as conn:
            # Get employees and training courses
            employees = pd.read_sql("SELECT EmployeeKey FROM employee WHERE IsActive = 1", conn)
            courses = pd.read_sql("SELECT TrainingCourseKey, course_id, mandatory FROM training_course", conn)
            
            enrollment_records = []
            
            for _, employee in employees.iterrows():
                # Each employee enrolls in 1-2 courses
                import random
                num_enrollments = random.randint(1, min(2, len(courses)))
                enrolled_courses = courses.sample(n=num_enrollments)
                
                for _, course in enrolled_courses.iterrows():
                    # Generate enrollment
                    enroll_date = datetime.now().date() - timedelta(days=random.randint(10, 60))
                    
                    enrollment_record = {
                        'EmployeeKey': int(employee['EmployeeKey']),
                        'TrainingCourseKey': int(course['TrainingCourseKey']),
                        'enroll_date': enroll_date,
                        'status': 'Enrolled'
                    }
                    
                    enrollment_records.append(enrollment_record)
            
            # Insert enrollments and generate results
            for record in enrollment_records:
                # Insert enrollment
                insert_enrollment_sql = text("""
                INSERT INTO training_enrollment (
                    EmployeeKey, TrainingCourseKey, enroll_date, status,
                    CreateDate, LastModifiedDate
                ) VALUES (
                    :EmployeeKey, :TrainingCourseKey, :enroll_date, :status,
                    GETDATE(), GETDATE()
                )
                """)
                
                conn.execute(insert_enrollment_sql, record)
                
                # Get the inserted enrollment key
                enrollment_key_query = text("""
                SELECT TrainingEnrollmentKey FROM training_enrollment
                WHERE EmployeeKey = :EmployeeKey AND TrainingCourseKey = :TrainingCourseKey
                """)
                
                enrollment_result = conn.execute(enrollment_key_query, {
                    'EmployeeKey': record['EmployeeKey'],
                    'TrainingCourseKey': record['TrainingCourseKey']
                })
                enrollment_row = enrollment_result.fetchone()
                
                if enrollment_row:
                    enrollment_key = enrollment_row[0]
                    
                    # Generate training result (70% chance of completion)
                    import random
                    if random.random() < 0.7:
                        completion_date = record['enroll_date'] + timedelta(days=random.randint(7, 30))
                        score = round(random.uniform(70.0, 95.0), 1)
                        result = 'Passed' if score >= 75 else 'Failed'
                        
                        insert_result_sql = text("""
                        INSERT INTO training_result (
                            TrainingEnrollmentKey, result, score, CompletionDate,
                            attendance_status, test_taken,
                            CreateDate, LastModifiedDate
                        ) VALUES (
                            :enrollment_key, :result, :score, :completion_date,
                            :attendance, :test_taken,
                            GETDATE(), GETDATE()
                        )
                        """)
                        
                        conn.execute(insert_result_sql, {
                            'enrollment_key': enrollment_key,
                            'result': result,
                            'score': score,
                            'completion_date': completion_date,
                            'attendance': 'Present',
                            'test_taken': 'Yes'
                        })
        
        logger.info(f"✅ Generated {len(enrollment_records)} training enrollments and results")
    
    def check_data_status(self):
        """Check current data status in NDS"""
        logger.info("📊 Checking NDS data status...")
        
        tables_to_check = [
            'employee', 'bu', 'staff_level', 'tech_group', 'skill',
            'project', 'timesheet', 'project_allocation',
            'training_course', 'training_enrollment', 'training_result'
        ]
        
        with self.nds_engine.connect() as conn:
            for table in tables_to_check:
                try:
                    result = conn.execute(text(f"SELECT COUNT(*) FROM {table}"))
                    count = result.scalar()
                    logger.info(f"  {table}: {count:,} records")
                except Exception as e:
                    logger.warning(f"  {table}: Error - {str(e)}")


def main():
    """Main execution function"""
    try:
        loader = CompleteNDSLoader()
        
        # Check current status
        loader.check_data_status()
        
        # Load missing data
        loader.load_missing_nds_data()
        
        # Check final status
        print("\n📊 Final NDS Data Status:")
        loader.check_data_status()
        
        print("\n✅ NDS data loading completed! Ready for DDS ETL.")
        
    except Exception as e:
        logger.error(f"💥 Critical error: {str(e)}")
        raise


if __name__ == '__main__':
    main()
