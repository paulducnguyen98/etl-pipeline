-- Reset NDS Database Tables
-- Use DELETE instead of TRUNCATE to handle complex foreign key dependencies
USE NdsEdwDB;
GO

PRINT 'Starting NDS table reset process using DELETE statements...';

-- Disable foreign key constraints temporarily for faster deletion
EXEC sp_MSforeachtable "ALTER TABLE ? NOCHECK CONSTRAINT all"
PRINT 'Foreign key constraints disabled temporarily';

-- Step 1: Delete from all tables in reverse dependency order
PRINT 'Deleting data from all tables...';

-- Delete from the most dependent tables first
IF OBJECT_ID('timesheet', 'U') IS NOT NULL
BEGIN
    DELETE FROM timesheet;
    PRINT '✅ Cleared timesheet';
END

IF OBJECT_ID('training_result', 'U') IS NOT NULL
BEGIN
    DELETE FROM training_result;
    PRINT '✅ Cleared training_result';
END

IF OBJECT_ID('training_enrollment', 'U') IS NOT NULL
BEGIN
    DELETE FROM training_enrollment;
    PRINT '✅ Cleared training_enrollment';
END

IF OBJECT_ID('employee_skill', 'U') IS NOT NULL
BEGIN
    DELETE FROM employee_skill;
    PRINT '✅ Cleared employee_skill';
END

IF OBJECT_ID('project_allocation', 'U') IS NOT NULL
BEGIN
    DELETE FROM project_allocation;
    PRINT '✅ Cleared project_allocation';
END

IF OBJECT_ID('staff_level_skill_requirements', 'U') IS NOT NULL
BEGIN
    DELETE FROM staff_level_skill_requirements;
    PRINT '✅ Cleared staff_level_skill_requirements';
END

-- Delete from dimension tables
IF OBJECT_ID('project', 'U') IS NOT NULL
BEGIN
    DELETE FROM project;
    PRINT '✅ Cleared project';
END

IF OBJECT_ID('training_course', 'U') IS NOT NULL
BEGIN
    DELETE FROM training_course;
    PRINT '✅ Cleared training_course';
END

IF OBJECT_ID('employee', 'U') IS NOT NULL
BEGIN
    DELETE FROM employee;
    PRINT '✅ Cleared employee';
END

IF OBJECT_ID('skill', 'U') IS NOT NULL
BEGIN
    DELETE FROM skill;
    PRINT '✅ Cleared skill';
END

IF OBJECT_ID('tech_group', 'U') IS NOT NULL
BEGIN
    DELETE FROM tech_group;
    PRINT '✅ Cleared tech_group';
END

IF OBJECT_ID('staff_level', 'U') IS NOT NULL
BEGIN
    DELETE FROM staff_level;
    PRINT '✅ Cleared staff_level';
END

IF OBJECT_ID('bu', 'U') IS NOT NULL
BEGIN
    DELETE FROM bu;
    PRINT '✅ Cleared bu';
END

IF OBJECT_ID('SkillLevelReference', 'U') IS NOT NULL
BEGIN
    DELETE FROM SkillLevelReference;
    PRINT '✅ Cleared SkillLevelReference';
END

-- Re-enable foreign key constraints
EXEC sp_MSforeachtable "ALTER TABLE ? WITH CHECK CHECK CONSTRAINT all"
PRINT 'Foreign key constraints re-enabled';

-- Reset identity columns if they exist
PRINT 'Resetting identity columns...';

DECLARE @sql NVARCHAR(MAX) = '';
SELECT @sql = @sql + 'DBCC CHECKIDENT(''' + TABLE_SCHEMA + '.' + TABLE_NAME + ''', RESEED, 0);' + CHAR(13)
FROM INFORMATION_SCHEMA.TABLES 
WHERE TABLE_TYPE = 'BASE TABLE'
AND TABLE_SCHEMA = 'dbo';

IF LEN(@sql) > 0
BEGIN
    EXEC sp_executesql @sql;
    PRINT '✅ Identity columns reset';
END

PRINT '🎉 NDS database reset completed successfully!';
PRINT 'All tables are now empty and ready for fresh ETL load.';
GO
