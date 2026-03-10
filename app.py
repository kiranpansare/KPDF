import os
import json
import pandas as pd
import streamlit as st
from st_aggrid import AgGrid, GridOptionsBuilder, GridUpdateMode, DataReturnMode

# --- CONFIG & DIRECTORIES ---
st.set_page_config(page_title="KPDF ETL Tool", layout="wide")

PIPELINES_DIR = "pipelines"
PROCESSED_DIR = "Processed"
INPUT_DIR = "Input"

# Create required directories if they don't exist
os.makedirs(PIPELINES_DIR, exist_ok=True)
os.makedirs(PROCESSED_DIR, exist_ok=True)
os.makedirs(INPUT_DIR, exist_ok=True)

# --- SESSION STATE INITIALIZATION ---
if 'df' not in st.session_state:
    st.session_state.df = None
if 'original_df' not in st.session_state:
    st.session_state.original_df = None
if 'pipeline_steps' not in st.session_state:
    st.session_state.pipeline_steps = []
if 'delimiter' not in st.session_state:
    st.session_state.delimiter = ','
if 'loaded_file_name' not in st.session_state:
    st.session_state.loaded_file_name = None

# --- HELPER FUNCTIONS ---
def apply_pipeline(df, steps):
    """Applies a list of transformation steps to a DataFrame sequentially."""
    working_df = df.copy()
    try:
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
                    # Coerce to numeric just in case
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
                # Provide a safer environment for eval, though pandas eval is robust.
                try:
                    working_df[new_col] = working_df.eval(expr)
                except Exception as eval_err:
                    return working_df, f"Eval Error in '{expr}': {str(eval_err)}"
                    
            elif action == 'restructure_columns':
                ordered_cols = step['ordered_columns']
                # Ensure all requested columns actually exist to prevent errors
                valid_cols = [c for c in ordered_cols if c in working_df.columns]
                working_df = working_df[valid_cols]
                        
        return working_df, None
    except Exception as e:
        return working_df, f"Application Error: {str(e)}"

def add_step(step_dict):
    st.session_state.pipeline_steps.append(step_dict)
    st.rerun()

# --- UI LAYOUT ---
st.title("🗃️ KPDF Data Transformation Tool")
st.markdown("Extract, Transform, and Load standard tabular data (CSV, TXT) with customizable rules.")

# --- SIDEBAR: FILE UPLOAD & PIPELINE SAVE ---
with st.sidebar:
    st.header("1. Extract (Upload)")
    st.session_state.delimiter = st.text_input("Delimiter (e.g. `,` or `|`)", value=st.session_state.delimiter)
    
    uploaded_file = st.file_uploader("Upload Client Data (CSV/TXT)", type=['csv', 'txt'])
    
    if uploaded_file is not None:
        if st.session_state.loaded_file_name != uploaded_file.name:
            try:
                # Save input file to Input/YYYYMMDD/ folder
                import datetime
                date_folder = datetime.datetime.now().strftime("%Y%m%d")
                save_dir = os.path.join(INPUT_DIR, date_folder)
                os.makedirs(save_dir, exist_ok=True)
                save_path = os.path.join(save_dir, uploaded_file.name)
                
                # Reset file pointer and save physical copy
                uploaded_file.seek(0)
                with open(save_path, "wb") as f:
                    f.write(uploaded_file.read())
                    
                # Read into Pandas
                uploaded_file.seek(0)
                df = pd.read_csv(uploaded_file, delimiter=st.session_state.delimiter)
                # Store the raw original data
                st.session_state.original_df = df.copy()
                st.session_state.df = df.copy()
                st.session_state.loaded_file_name = uploaded_file.name
                
                st.success(f"File loaded and saved to `Input/{date_folder}/{uploaded_file.name}`!")
            except Exception as e:
                st.error(f"Error reading file: {e}")
            
    st.divider()
    
    st.header("3. Pipeline Management")
    
    # Load Pipeline Feature
    st.subheader("Load Existing")
    available_pipelines = [f.replace('.json', '') for f in os.listdir(PIPELINES_DIR) if f.endswith('.json')]
    if available_pipelines:
        selected_pipeline = st.selectbox("Select Pipeline", options=["-- Select --"] + available_pipelines)
        if selected_pipeline != "-- Select --":
            if st.button("Load Configuration", use_container_width=True):
                file_path = os.path.join(PIPELINES_DIR, f"{selected_pipeline}.json")
                with open(file_path, "r") as f:
                    config = json.load(f)
                st.session_state.delimiter = config.get("delimiter", ",")
                st.session_state.pipeline_steps = config.get("steps", [])
                st.success(f"Pipeline '{selected_pipeline}' loaded!")
                st.rerun()
    else:
        st.info("No saved pipelines found.")
        
    st.subheader("Save Current")
    proj_name = st.text_input("Project Name (for Pipeline)")
    
    if st.button("Save Pipeline", type="primary", use_container_width=True):
        if not proj_name:
            st.warning("Please enter a Project Name.")
        elif not st.session_state.pipeline_steps and st.session_state.delimiter == ',':
            st.warning("No transformation steps configured.")
        else:
            export_data = {
                "project_name": proj_name,
                "delimiter": st.session_state.delimiter,
                "steps": st.session_state.pipeline_steps
            }
            file_path = os.path.join(PIPELINES_DIR, f"{proj_name}.json")
            with open(file_path, "w") as f:
                json.dump(export_data, f, indent=4)
            st.success(f"Pipeline saved to `pipelines/{proj_name}.json`")

# --- MAIN AREA: TRANSFORMATION & PREVIEW ---
if st.session_state.original_df is not None:
    
    # 1. APPLY PIPELINE TO CURRENT DATA
    st.session_state.df, err = apply_pipeline(st.session_state.original_df, st.session_state.pipeline_steps)
    if err:
        st.error(f"Error applying pipeline step: {err}")

    # 2. TRANSFORMATION CONTROLS
    st.header("2. Transform Data")
    
    col1, col2, col3 = st.columns(3)
    
    with col1:
        with st.expander("🗑️ Drop Columns"):
            cols_to_drop = st.multiselect("Select columns to drop:", options=st.session_state.df.columns)
            if st.button("Apply Drop"):
                if cols_to_drop:
                    add_step({"action": "drop_columns", "columns": cols_to_drop})
                    
        with st.expander("🔄 Restructure Columns"):
            st.info("Select and order the exact columns you want to keep.")
            ordered_cols = st.multiselect("Columns in specific order:", options=st.session_state.df.columns, default=st.session_state.df.columns.tolist())
            if st.button("Apply Restructure"):
                if ordered_cols:
                    add_step({"action": "restructure_columns", "ordered_columns": ordered_cols})
    
    with col2:
        with st.expander("🔗 Append Columns"):
            cols_to_combine = st.multiselect("Select columns to combine:", options=st.session_state.df.columns)
            sep = st.text_input("Separator (e.g. `_` or `-`)", value="-")
            new_append_name = st.text_input("New Appended Column Name", value="appended_col")
            if st.button("Apply Append"):
                if len(cols_to_combine) >= 2 and new_append_name:
                    add_step({"action": "append_columns", "columns": cols_to_combine, "separator": sep, "new_col_name": new_append_name})
                    
    with col3:
        with st.expander("🔢 Basic Math"):
            numeric_cols = st.session_state.df.select_dtypes(include=['number']).columns.tolist()
            if len(numeric_cols) >= 2:
                m_col1 = st.selectbox("Column 1", options=numeric_cols, key="m1")
                m_op = st.selectbox("Operation", options=["Add (+)", "Subtract (-)", "Multiply (*)", "Divide (/)"])
                m_col2 = st.selectbox("Column 2", options=numeric_cols, key="m2")
                new_math_name = st.text_input("New Math Column Name", value="calc_result")
                if st.button("Apply Math"):
                    if new_math_name:
                        add_step({"action": "math_operation", "col1": m_col1, "col2": m_col2, "operation": m_op, "new_col_name": new_math_name})
            else:
                st.info("Need at least 2 numeric columns for math ops.")
                
        with st.expander("🧠 Custom Logic / Expression"):
            st.markdown("Use pandas eval syntax. e.g. `colA + colB * 10` or `colX > 100`")
            expr = st.text_input("Expression:")
            new_expr_name = st.text_input("Result Column Name", value="logic_result")
            if st.button("Apply Logic"):
                if expr and new_expr_name:
                    add_step({"action": "eval_expression", "expression": expr, "new_col_name": new_expr_name})

    # 3. SHOW CURRENT PIPELINE STEPS
    if st.session_state.pipeline_steps:
        st.write("### Active Pipeline Steps")
        for i, step in enumerate(st.session_state.pipeline_steps):
            st.write(f"{i+1}. **{step['action']}**: {step}")
            
        if st.button("Clear Pipeline"):
            st.session_state.pipeline_steps = []
            st.rerun()

    # 4. DATA PREVIEW (AGGRID)
    st.write("### Data Preview (Drag columns to reorder)")
    
    # Configure AgGrid
    gb = GridOptionsBuilder.from_dataframe(st.session_state.df)
    gb.configure_default_column(editable=False, groupable=True, sortable=True, filter=True, flex=1) # flex=1 auto-expands columns
    # Allows drag and drop column reordering natively
    gridOptions = gb.build()

    grid_response = AgGrid(
        st.session_state.df,
        gridOptions=gridOptions,
        update_mode=GridUpdateMode.MODEL_CHANGED,
        data_return_mode=DataReturnMode.FILTERED_AND_SORTED,
        fit_columns_on_grid_load=True, # Forces width expansion
        theme='streamlit',
        height=500,
        enable_enterprise_modules=False
    )
    
    # Update DataFrame based on AgGrid interactions (like filtering or sorting)
    processed_df = grid_response['data']

    # 5. DATA EXPORT
    st.divider()
    e_col1, e_col2 = st.columns(2)
    
    with e_col1:
        if st.button("Process & Save to 'Processed' Folder", type="primary"):
            import datetime
            ts = datetime.datetime.now().strftime("%Y%md_%H%M%S")
            safe_filename = uploaded_file.name if uploaded_file else "export.csv"
            out_name = f"processed_{ts}_{safe_filename}"
            out_path = os.path.join(PROCESSED_DIR, out_name)
            
            processed_df.to_csv(out_path, index=False)
            st.success(f"File successfully saved to `{out_path}`!")
            
    with e_col2:
        csv_data = processed_df.to_csv(index=False).encode('utf-8')
        st.download_button(
            label="Download Current CSV",
            data=csv_data,
            file_name="kpdf_export.csv",
            mime="text/csv"
        )
else:
    st.info("👋 Welcome to KPDF! Please start by assigning a delimiter and uploading a file in the sidebar.")
