import pandas as pd

def transform_skill(raw_df):
    """
    Transform Raw_Skillset_Management to Skill dimension
    Extract skills from skillset management data
    """
    df = pd.DataFrame()
    
    # Create standard skill data to match expected NDS structure
    skill_data = [
        {'skill_id': 'SK_JAVA', 'skill_name': 'Java Core', 'skill_type': 'Technical'},
        {'skill_id': 'SK_SPRING', 'skill_name': 'Spring Boot', 'skill_type': 'Technical'},
        {'skill_id': 'SK_SQL', 'skill_name': 'SQL Server', 'skill_type': 'Technical'},
        {'skill_id': 'SK_REACT', 'skill_name': 'ReactJS', 'skill_type': 'Technical'},
        {'skill_id': 'SK_PM', 'skill_name': 'Project Management', 'skill_type': 'Soft'},
        {'skill_id': 'SK_COMM', 'skill_name': 'Communication', 'skill_type': 'Soft'}
    ]
    
    # If we have skillset data, we can also extract from there
    if 'Skill_Name_Raw' in raw_df.columns and not raw_df['Skill_Name_Raw'].empty:
        unique_skills = raw_df['Skill_Name_Raw'].dropna().unique()
        
        # Add skills from staging data
        for skill in unique_skills:
            skill_lower = str(skill).lower()
            skill_id = f"SK_{skill.upper().replace(' ', '_').replace('-', '_')}"
            
            # Determine skill type
            if any(tech in skill_lower for tech in ['python', 'java', 'sql', 'react', 'angular', '.net', 'c#', 'javascript']):
                skill_type = 'Technical'
            else:
                skill_type = 'Soft'
                
            # Check if not already in our standard list
            if not any(s['skill_name'].lower() == skill_lower for s in skill_data):
                skill_data.append({
                    'skill_id': skill_id,
                    'skill_name': skill,
                    'skill_type': skill_type
                })
    
    df = pd.DataFrame(skill_data)
    
    # Add audit columns
    now = pd.Timestamp.now()
    df["CreateDate"] = now
    df["LastModifiedDate"] = now
    
    return df
