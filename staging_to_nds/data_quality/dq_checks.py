def check_quality(df, required_cols):
    for col in required_cols:
        if df[col].isnull().any():
            return False, col
    return True, None
