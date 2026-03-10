import argparse
import json
import os
import pandas as pd
from datetime import datetime

PIPELINES_DIR = "pipelines"
PROCESSED_DIR = "Processed"

def apply_pipeline(df, steps):
    """Headless application of pipeline steps to a dataframe."""
    working_df = df.copy()
    
    for step in steps:
        action = step['action']
        if action == 'drop_columns':
            cols_to_drop = [col for col in step['columns'] if col in working_df.columns]
            working_df = working_df.drop(columns=cols_to_drop)
            
        elif action == 'append_columns':
            new_col_name = step['new_col_name']
            sep = step['separator']
            cols_to_combine = [col for col in step['columns'] if col in working_df.columns]
            if cols_to_combine:
                working_df[new_col_name] = working_df[cols_to_combine].astype(str).agg(sep.join, axis=1)
                
        elif action == 'math_operation':
            col1 = step['col1']
            col2 = step['col2']
            op = step['operation']
            new_col = step['new_col_name']
            
            if col1 in working_df.columns and col2 in working_df.columns:
                num1 = pd.to_numeric(working_df[col1], errors='coerce')
                num2 = pd.to_numeric(working_df[col2], errors='coerce')
                
                if op == 'Add (+)':
                    working_df[new_col] = num1 + num2
                elif op == 'Subtract (-)':
                    working_df[new_col] = num1 - num2
                elif op == 'Multiply (*)':
                    working_df[new_col] = num1 * num2
                elif op == 'Divide (/)':
                    working_df[new_col] = num1 / num2
                    
        elif action == 'eval_expression':
            expr = step['expression']
            new_col = step['new_col_name']
            try:
                working_df[new_col] = working_df.eval(expr)
            except Exception as eval_err:
                print(f"Eval Error in '{expr}': {str(eval_err)}")
                
        elif action == 'restructure_columns':
            ordered_cols = step['ordered_columns']
            valid_cols = [c for c in ordered_cols if c in working_df.columns]
            working_df = working_df[valid_cols]
                    
    return working_df

def main():
    parser = argparse.ArgumentParser(description="KPDF Headless ETL Execution")
    parser.add_argument("--project", required=True, help="Name of the saved project pipeline (without .json)")
    parser.add_argument("--input", required=True, help="Path to the input CSV/TXT file")
    
    args = parser.parse_args()
    
    # 1. Load configuration
    config_path = os.path.join(PIPELINES_DIR, f"{args.project}.json")
    if not os.path.exists(config_path):
        print(f"ERROR: Pipeline configuration '{config_path}' not found.")
        return
        
    with open(config_path, "r") as f:
        config = json.load(f)
        
    delimiter = config.get("delimiter", ",")
    steps = config.get("steps", [])
    
    print(f"Loaded pipeline '{args.project}' with {len(steps)} steps.")
    
    # 2. Read Input Data
    try:
        df = pd.read_csv(args.input, delimiter=delimiter)
        print(f"Successfully loaded {len(df)} rows from {args.input}.")
    except Exception as e:
        print(f"ERROR: Failed to read input file. {e}")
        return
        
    # 3. Process Data
    print("Applying transformations...")
    transformed_df = apply_pipeline(df, steps)
    
    # 4. Save to Processed Folder
    os.makedirs(PROCESSED_DIR, exist_ok=True)
    
    base_name = os.path.basename(args.input)
    ts = datetime.now().strftime("%Y%md_%H%M%S")
    out_name = f"processed_{ts}_{base_name}"
    out_path = os.path.join(PROCESSED_DIR, out_name)
    
    transformed_df.to_csv(out_path, index=False)
    print(f"SUCCESS! Transformed data saved to: {out_path}")

if __name__ == "__main__":
    main()
