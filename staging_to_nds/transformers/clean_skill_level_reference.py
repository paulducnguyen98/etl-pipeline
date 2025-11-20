import pandas as pd

def transform_skill_level_reference(raw_df):
    """
    Create SkillLevelReference dimension
    This is a standard reference table for skill levels matching the expected structure
    """
    df = pd.DataFrame()
    
    # Create skill level reference data to match the expected NDS structure
    skill_level_data = [
        {'SkillLevelName': 'NONE', 'SortOrder': 0},
        {'SkillLevelName': 'Basic', 'SortOrder': 1},
        {'SkillLevelName': 'Beginner', 'SortOrder': 2},
        {'SkillLevelName': 'Intermediate', 'SortOrder': 3},
        {'SkillLevelName': 'Good', 'SortOrder': 4},
        {'SkillLevelName': 'Advanced', 'SortOrder': 5},
        {'SkillLevelName': 'Expert', 'SortOrder': 6}
    ]
    
    df = pd.DataFrame(skill_level_data)
    
    return df
