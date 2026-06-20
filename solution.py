"""
ETL Pipeline Orchestrator with Checkpointing and Recovery

This script implements a production-style ETL pipeline for processing HR and Payroll data.
It includes checkpointing, recovery, structured logging, and lineage tracking.
"""

import os
import time
import random
import string
import numpy as np
import pandas as pd
from typing import Dict, List, Optional, Callable
from pathlib import Path
import json
from datetime import datetime, timedelta

class PipelineOrchestrator:
    """Orchestrates ETL pipeline stages with checkpointing and recovery"""
    
    def __init__(self):
        self.stages = {}  # {stage_name: (function, depends_on)}
        self.completed_stages = set()
        self.logs = []
        self.lineage = {}  # {column_name: stage_name}
        self.checkpoint_dir = 'checkpoints'
        self.log_file = 'pipeline_log.csv'
        os.makedirs(self.checkpoint_dir, exist_ok=True)
    
    def register_stage(self, name: str, fn: Callable, depends_on: List[str] = []):
        """Register a pipeline stage with dependencies"""
        for dep in depends_on:
            if dep not in self.stages and dep != '':
                raise ValueError(f"Dependency {dep} not registered")
        self.stages[name] = (fn, depends_on)
    
    def run(self, resume: bool = False):
        """Execute pipeline stages in dependency order"""
        execution_order = self._topological_sort()
        print("── EXECUTION ORDER ──")
        print("\n".join(execution_order))
        print()
        
        for stage_name in execution_order:
            if resume and self._is_stage_complete(stage_name):
                print(f"Skipping completed stage: {stage_name}")
                continue
            
            print(f"Running stage: {stage_name}")
            start_time = time.time()
            
            try:
                # Execute stage function
                result_df = self.stages[stage_name][0](self)
                
                # Validate output
                if not isinstance(result_df, pd.DataFrame):
                    raise ValueError(f"Stage {stage_name} did not return a DataFrame")
                
                self._validate_output(result_df, stage_name)
                
                # Track lineage
                for col in result_df.columns:
                    if col not in self.lineage:
                        self.lineage[col] = stage_name
                
                # Save checkpoint
                self.checkpoint(stage_name, result_df)
                
                # Log success
                elapsed = time.time() - start_time
                self._log_stage(stage_name, 'SUCCESS', 0, len(result_df), elapsed)
                self.completed_stages.add(stage_name)
                
            except Exception as e:
                # Log error
                elapsed = time.time() - start_time
                self._log_stage(stage_name, f'ERROR: {str(e)}', 0, 0, elapsed)
                print(f"Error in stage {stage_name}: {str(e)}")
                raise
    
    def _topological_sort(self) -> List[str]:
        """Topological sort to determine execution order"""
        visited = set()
        order = []
        
        def dfs(node):
            if node in visited:
                return
            visited.add(node)
            for dep in self.stages[node][1]:
                if dep:
                    dfs(dep)
            order.append(node)
        
        for node in self.stages:
            if node not in visited:
                dfs(node)
        return order
    
    def _is_stage_complete(self, stage_name: str) -> bool:
        """Check if stage has been completed (checkpoint exists)"""
        checkpoint_path = os.path.join(self.checkpoint_dir, f"{stage_name}.csv")
        return os.path.exists(checkpoint_path)
    
    def _validate_output(self, df: pd.DataFrame, stage_name: str):
        """Validate DataFrame output"""
        if df.empty:
            raise ValueError(f"Stage {stage_name} produced empty DataFrame")
        if len(df) < 10:  # Example threshold
            raise ValueError(f"Stage {stage_name} produced too few rows: {len(df)}")
    
    def _log_stage(self, name: str, status: str, rows_in: int, rows_out: int, elapsed: float):
        """Log stage execution details"""
        log_entry = {
            'timestamp': time.strftime('%Y-%m-%d %H:%M:%S'),
            'stage': name,
            'status': status,
            'rows_in': rows_in,
            'rows_out': rows_out,
            'elapsed_seconds': round(elapsed, 2)
        }
        self.logs.append(log_entry)
        # Append to CSV
        pd.DataFrame([log_entry]).to_csv(self.log_file, mode='a', 
                                        header=not os.path.exists(self.log_file), 
                                        index=False)
    
    def checkpoint(self, stage_name: str, result_df: pd.DataFrame):
        """Save stage output to checkpoint"""
        checkpoint_path = os.path.join(self.checkpoint_dir, f"{stage_name}.csv")
        result_df.to_csv(checkpoint_path, index=False)
    
    def load_checkpoint(self, stage_name: str) -> Optional[pd.DataFrame]:
        """Load checkpoint if exists"""
        checkpoint_path = os.path.join(self.checkpoint_dir, f"{stage_name}.csv")
        if os.path.exists(checkpoint_path):
            return pd.read_csv(checkpoint_path)
        return None
    
    def generate_lineage_report(self) -> Dict[str, str]:
        """Generate lineage report mapping columns to stages"""
        with open('lineage.json', 'w') as f:
            json.dump(self.lineage, f, indent=2)
        return self.lineage

# Stage functions
def extract_employees(orchestrator: PipelineOrchestrator) -> pd.DataFrame:
    """Extract employee data from CSV"""
    df = pd.read_csv('employees.csv')
    return df

def extract_attendance(orchestrator: PipelineOrchestrator) -> pd.DataFrame:
    """Extract attendance data from CSV"""
    df = pd.read_csv('attendance.csv')
    return df

def extract_rates(orchestrator: PipelineOrchestrator) -> pd.DataFrame:
    """Extract payroll rates from CSV"""
    df = pd.read_csv('payroll_rates.csv')
    return df

def clean_employees(orchestrator: PipelineOrchestrator) -> pd.DataFrame:
    """Clean employee data"""
    df = orchestrator.load_checkpoint('extract_employees')
    # Fill missing manager_id
    df['manager_id'] = df['manager_id'].fillna(0).astype(int)
    # Standardize department names
    df['dept'] = df['dept'].str.title()
    return df

def clean_attendance(orchestrator: PipelineOrchestrator) -> pd.DataFrame:
    """Clean attendance data"""
    df = orchestrator.load_checkpoint('extract_attendance')
    # Convert to datetime
    df['clock_in'] = pd.to_datetime(df['clock_in'])
    df['clock_out'] = pd.to_datetime(df['clock_out'])
    # Recalculate hours_worked and overtime
    df['hours_worked'] = (df['clock_out'] - df['clock_in']).dt.total_seconds() / 3600
    df['overtime'] = df['hours_worked'] - 8
    df['overtime'] = df['overtime'].clip(lower=0)
    # Flag anomalies (e.g., negative hours, >24 hours)
    df['anomaly_flag'] = (df['hours_worked'] <= 0) | (df['hours_worked'] > 24)
    return df

def join_data(orchestrator: PipelineOrchestrator) -> pd.DataFrame:
    """Join all data sources"""
    employees = orchestrator.load_checkpoint('clean_employees')
    attendance = orchestrator.load_checkpoint('clean_attendance')
    rates = orchestrator.load_checkpoint('extract_rates')
    
    # Merge employees and attendance
    df = pd.merge(attendance, employees, on='emp_id', how='left')
    # Merge with rates
    df = pd.merge(df, rates, on=['dept', 'role'], how='left')
    return df

def calculate_payroll(orchestrator: PipelineOrchestrator) -> pd.DataFrame:
    """Calculate payroll amounts"""
    df = orchestrator.load_checkpoint('join_data')
    # Calculate gross pay
    df['regular_hours'] = df['hours_worked'] - df['overtime']
    df['gross_pay'] = df['regular_hours'] * df['base_rate'] + df['overtime'] * df['overtime_rate']
    # Tax calculation
    df['tax_bracket'] = df['tax_bracket'].str.replace('%', '').astype(float) / 100
    df['tax'] = df['gross_pay'] * df['tax_bracket']
    # Net pay
    df['net_pay'] = df['gross_pay'] - df['tax']
    return df

def aggregate_monthly(orchestrator: PipelineOrchestrator) -> pd.DataFrame:
    """Aggregate payroll data monthly"""
    df = orchestrator.load_checkpoint('calculate_payroll')
    # Extract month from date
    df['month'] = pd.to_datetime(df['date']).dt.to_period('M')
    # Aggregate
    monthly = df.groupby(['emp_id', 'month']).agg(
        total_hours=('hours_worked', 'sum'),
        total_overtime=('overtime', 'sum'),
        total_gross=('gross_pay', 'sum'),
        total_tax=('tax', 'sum'),
        total_net=('net_pay', 'sum')
    ).reset_index()
    return monthly

def load_report(orchestrator: PipelineOrchestrator) -> pd.DataFrame:
    """Load final reports to disk"""
    payroll = orchestrator.load_checkpoint('calculate_payroll')
    monthly = orchestrator.load_checkpoint('aggregate_monthly')
    
    # Write payroll report to Excel with multiple sheets
    with pd.ExcelWriter('payroll_report.xlsx', engine='openpyxl') as writer:
        # Write daily payroll
        payroll.to_excel(writer, sheet_name='DailyPayroll', index=False)
        # Write by department
        departments = payroll['dept'].unique()
        for dept in departments[:5]:  # Limit to 5 sheets for brevity
            payroll[payroll['dept'] == dept].to_excel(writer, sheet_name=f"{dept}Payroll", index=False)
    
    # Write monthly summary
    monthly.to_csv('monthly_summary.csv', index=False)
    
    # Return monthly data as final output
    return monthly

# Data generation functions
def generate_sample_data():
    """Generate sample HR and Payroll data"""
    # Generate employees.csv
    num_employees = 300
    depts = ['HR', 'IT', 'Sales', 'Engineering', 'Marketing', 'Finance', 'Operations']
    roles_per_dept = {
        'HR': ['Recruiter', 'HR Manager', 'Payroll Specialist'],
        'IT': ['Engineer', 'System Admin', 'Developer'],
        'Sales': ['Executive', 'Manager', 'Representative'],
        'Engineering': ['Engineer', 'Senior Engineer', 'Manager'],
        'Marketing': ['Coordinator', 'Manager', 'Analyst'],
        'Finance': ['Accountant', 'Analyst', 'Manager'],
        'Operations': ['Coordinator', 'Manager']  # 2 roles to get 20 total
    }
    
    salaries = {
        'HR': {'Recruiter': 50000, 'HR Manager': 80000, 'Payroll Specialist': 55000},
        'IT': {'Engineer': 75000, 'System Admin': 65000, 'Developer': 70000},
        'Sales': {'Executive': 60000, 'Manager': 90000, 'Representative': 50000},
        'Engineering': {'Engineer': 80000, 'Senior Engineer': 95000, 'Manager': 110000},
        'Marketing': {'Coordinator': 45000, 'Manager': 85000, 'Analyst': 60000},
        'Finance': {'Accountant': 55000, 'Analyst': 65000, 'Manager': 95000},
        'Operations': {'Coordinator': 40000, 'Manager': 80000}
    }
    
    first_names = ['John', 'Jane', 'Robert', 'Emily', 'Michael', 'Sarah', 'David', 'Laura', 'James', 'Jessica']
    last_names = ['Smith', 'Johnson', 'Williams', 'Brown', 'Jones', 'Garcia', 'Miller', 'Davis', 'Rodriguez', 'Martinez']
    
    employees = []
    for emp_id in range(1, num_employees + 1):
        dept = random.choice(depts)
        role = random.choice(roles_per_dept[dept])
        name = f"{random.choice(first_names)} {random.choice(last_names)}"
        hire_date = datetime(2010, 1, 1) + timedelta(days=np.random.randint(0, 365*13))
        salary = salaries[dept][role]
        # Manager ID: 10% chance to be None (for testing cleaning)
        manager_id = random.choice([None, random.randint(1, emp_id-1) if emp_id > 1 else None])
        employees.append({
            'emp_id': emp_id,
            'name': name,
            'dept': dept,
            'role': role,
            'hire_date': hire_date.strftime('%Y-%m-%d'),
            'salary': salary,
            'manager_id': manager_id
        })
    
    employees_df = pd.DataFrame(employees)
    employees_df.to_csv('employees.csv', index=False)
    
    # Generate attendance.csv
    num_days = 20
    attendance = []
    for emp_id in range(1, num_employees + 1):
        for day in range(num_days):
            date = datetime(2023, 1, 1) + timedelta(days=day)
            # Generate clock_in between 8:00 AM and 10:00 AM
            clock_in_hour = random.randint(7, 10)
            clock_in_minute = random.randint(0, 59)
            clock_in = datetime(2023, 1, 1 + day, clock_in_hour, clock_in_minute)
            # Clock_out between 4:00 PM and 7:00 PM
            clock_out_hour = random.randint(16, 19)
            clock_out_minute = random.randint(0, 59)
            clock_out = datetime(2023, 1, 1 + day, clock_out_hour, clock_out_minute)
            # Calculate hours_worked
            hours_worked = (clock_out - clock_in).seconds / 3600
            # Overtime: if hours_worked > 8
            overtime = max(hours_worked - 8, 0) if hours_worked > 8 else 0
            # Leave_type: 5% chance
            leave_type = random.choice([None, None, None, None, 'Sick Leave', 'Vacation', 'Unpaid Leave'])
            attendance.append({
                'emp_id': emp_id,
                'date': date.strftime('%Y-%m-%d'),
                'clock_in': clock_in.strftime('%Y-%m-%d %H:%M'),
                'clock_out': clock_out.strftime('%Y-%m-%d %H:%M'),
                'hours_worked': hours_worked,
                'overtime': overtime,
                'leave_type': leave_type
            })
    
    attendance_df = pd.DataFrame(attendance)
    attendance_df.to_csv('attendance.csv', index=False)
    
    # Generate payroll_rates.csv
    payroll_data = []
    for dept in depts:
        for role in roles_per_dept[dept]:
            base_rate = salaries[dept][role] / 2080  # Assuming 2080 work hours per year
            overtime_rate = base_rate * 1.5
            tax_bracket = random.choice(['10%', '15%', '20%', '25%', '30%'])
            payroll_data.append({
                'dept': dept,
                'role': role,
                'base_rate': base_rate,
                'overtime_rate': overtime_rate,
                'tax_bracket': tax_bracket
            })
    
    payroll_rates_df = pd.DataFrame(payroll_data)
    payroll_rates_df.to_csv('payroll_rates.csv', index=False)

# Main execution
if __name__ == '__main__':
    # Generate sample data
    generate_sample_data()
    
    # Create orchestrator and register stages
    orchestrator = PipelineOrchestrator()
    
    # Register stages
    orchestrator.register_stage('extract_employees', extract_employees)
    orchestrator.register_stage('extract_attendance', extract_attendance)
    orchestrator.register_stage('extract_rates', extract_rates)
    orchestrator.register_stage('clean_employees', clean_employees, depends_on=['extract_employees'])
    orchestrator.register_stage('clean_attendance', clean_attendance, depends_on=['extract_attendance'])
    orchestrator.register_stage('join_data', join_data, depends_on=['clean_employees', 'clean_attendance', 'extract_rates'])
    orchestrator.register_stage('calculate_payroll', calculate_payroll, depends_on=['join_data'])
    orchestrator.register_stage('aggregate_monthly', aggregate_monthly, depends_on=['calculate_payroll'])
    orchestrator.register_stage('load_report', load_report, depends_on=['calculate_payroll', 'aggregate_monthly'])
    
    # Run pipeline
    print("── STARTING PIPELINE ──")
    orchestrator.run(resume=False)
    
    # Generate lineage report
    orchestrator.generate_lineage_report()
    
    # Print summary
    print("\n── SUMMARY ──")
    print(f"Total stages: {len(orchestrator.stages)}")
    print(f"Completed stages: {len(orchestrator.completed_stages)}")
    print(f"Total time: {sum(log['elapsed_seconds'] for log in orchestrator.logs):.2f} seconds")
    print(f"Total rows processed: {sum(log['rows_out'] for log in orchestrator.logs)}")
    print(f"Checkpoints saved in: {orchestrator.checkpoint_dir}")
    print(f"Lineage report generated: lineage.json")
    print(f"Log file: {orchestrator.log_file}")