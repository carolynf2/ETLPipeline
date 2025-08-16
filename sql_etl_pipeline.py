import sqlite3
import pandas as pd
import json
import logging
import os
from datetime import datetime, timedelta
from typing import Dict, List, Any, Optional, Callable, Union
from pathlib import Path
import warnings
warnings.filterwarnings('ignore')

class SQLETLPipeline:
    def __init__(self, db_path: str = "etl_database.db", log_level: str = "INFO"):
        self.db_path = db_path
        self.connection = None
        self.transformations = {}
        self.validation_rules = {}
        self.pipeline_config = {}
        
        # Setup logging
        logging.basicConfig(
            level=getattr(logging, log_level.upper()),
            format='%(asctime)s - %(levelname)s - %(message)s',
            handlers=[
                logging.FileHandler('etl_pipeline.log'),
                logging.StreamHandler()
            ]
        )
        self.logger = logging.getLogger(__name__)
        
        self._initialize_database()
    
    def _initialize_database(self) -> None:
        """Initialize the SQLite database and create metadata tables"""
        self.connection = sqlite3.connect(self.db_path)
        self.connection.execute("PRAGMA foreign_keys = ON")
        
        # Create ETL metadata tables
        self.connection.execute("""
            CREATE TABLE IF NOT EXISTS etl_runs (
                run_id INTEGER PRIMARY KEY AUTOINCREMENT,
                pipeline_name TEXT,
                start_time TIMESTAMP,
                end_time TIMESTAMP,
                status TEXT,
                records_processed INTEGER,
                errors_count INTEGER,
                config TEXT
            )
        """)
        
        self.connection.execute("""
            CREATE TABLE IF NOT EXISTS etl_logs (
                log_id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id INTEGER,
                timestamp TIMESTAMP,
                level TEXT,
                message TEXT,
                table_name TEXT,
                FOREIGN KEY (run_id) REFERENCES etl_runs(run_id)
            )
        """)
        
        self.connection.commit()
        self.logger.info(f"ETL Pipeline initialized with database: {self.db_path}")
    
    def add_extraction_source(self, source_name: str, source_config: Dict[str, Any]) -> None:
        """Add a data source configuration"""
        if 'sources' not in self.pipeline_config:
            self.pipeline_config['sources'] = {}
        
        self.pipeline_config['sources'][source_name] = source_config
        self.logger.info(f"Added extraction source: {source_name}")
    
    def add_transformation(self, table_name: str, transformation_func: Callable) -> None:
        """Add a transformation function for a specific table"""
        self.transformations[table_name] = transformation_func
        self.logger.info(f"Added transformation for table: {table_name}")
    
    def add_validation_rule(self, table_name: str, rule_name: str, rule_func: Callable) -> None:
        """Add a validation rule for a table"""
        if table_name not in self.validation_rules:
            self.validation_rules[table_name] = {}
        
        self.validation_rules[table_name][rule_name] = rule_func
        self.logger.info(f"Added validation rule '{rule_name}' for table: {table_name}")
    
    def extract_csv(self, file_path: str, **kwargs) -> pd.DataFrame:
        """Extract data from CSV file"""
        try:
            if not os.path.exists(file_path):
                raise FileNotFoundError(f"CSV file not found: {file_path}")
            
            df = pd.read_csv(file_path, **kwargs)
            self.logger.info(f"Extracted {len(df)} records from CSV: {file_path}")
            return df
        except Exception as e:
            self.logger.error(f"Error extracting CSV {file_path}: {str(e)}")
            raise
    
    def extract_json(self, file_path: str, **kwargs) -> pd.DataFrame:
        """Extract data from JSON file"""
        try:
            if not os.path.exists(file_path):
                raise FileNotFoundError(f"JSON file not found: {file_path}")
            
            df = pd.read_json(file_path, **kwargs)
            self.logger.info(f"Extracted {len(df)} records from JSON: {file_path}")
            return df
        except Exception as e:
            self.logger.error(f"Error extracting JSON {file_path}: {str(e)}")
            raise
    
    def extract_excel(self, file_path: str, **kwargs) -> pd.DataFrame:
        """Extract data from Excel file"""
        try:
            if not os.path.exists(file_path):
                raise FileNotFoundError(f"Excel file not found: {file_path}")
            
            df = pd.read_excel(file_path, **kwargs)
            self.logger.info(f"Extracted {len(df)} records from Excel: {file_path}")
            return df
        except Exception as e:
            self.logger.error(f"Error extracting Excel {file_path}: {str(e)}")
            raise
    
    def extract_sql(self, query: str, source_db: str = None) -> pd.DataFrame:
        """Extract data from another SQLite database"""
        try:
            conn = sqlite3.connect(source_db or self.db_path)
            df = pd.read_sql_query(query, conn)
            if source_db:
                conn.close()
            
            self.logger.info(f"Extracted {len(df)} records from SQL query")
            return df
        except Exception as e:
            self.logger.error(f"Error extracting from SQL: {str(e)}")
            raise
    
    def extract_data(self, source_name: str) -> pd.DataFrame:
        """Extract data based on source configuration"""
        if 'sources' not in self.pipeline_config or source_name not in self.pipeline_config['sources']:
            raise ValueError(f"Source '{source_name}' not configured")
        
        config = self.pipeline_config['sources'][source_name]
        source_type = config.get('type', '').lower()
        file_path = config.get('path', '')
        extract_params = config.get('params', {})
        
        if source_type == 'csv':
            return self.extract_csv(file_path, **extract_params)
        elif source_type == 'json':
            return self.extract_json(file_path, **extract_params)
        elif source_type == 'excel':
            return self.extract_excel(file_path, **extract_params)
        elif source_type == 'sql':
            query = config.get('query', '')
            source_db = config.get('source_db', None)
            return self.extract_sql(query, source_db)
        else:
            raise ValueError(f"Unsupported source type: {source_type}")
    
    def transform_data(self, df: pd.DataFrame, table_name: str) -> pd.DataFrame:
        """Apply transformations to the data"""
        try:
            if table_name in self.transformations:
                self.logger.info(f"Applying transformations to table: {table_name}")
                df = self.transformations[table_name](df)
                self.logger.info(f"Transformation completed for table: {table_name}")
            
            return df
        except Exception as e:
            self.logger.error(f"Error transforming data for {table_name}: {str(e)}")
            raise
    
    def validate_data(self, df: pd.DataFrame, table_name: str) -> Dict[str, Any]:
        """Validate data against defined rules"""
        validation_results = {
            'passed': True,
            'errors': [],
            'warnings': [],
            'record_count': len(df)
        }
        
        try:
            if table_name in self.validation_rules:
                self.logger.info(f"Validating data for table: {table_name}")
                
                for rule_name, rule_func in self.validation_rules[table_name].items():
                    try:
                        result = rule_func(df)
                        if isinstance(result, dict):
                            if not result.get('passed', True):
                                validation_results['passed'] = False
                                validation_results['errors'].extend(result.get('errors', []))
                                validation_results['warnings'].extend(result.get('warnings', []))
                        elif not result:
                            validation_results['passed'] = False
                            validation_results['errors'].append(f"Validation rule '{rule_name}' failed")
                    except Exception as e:
                        validation_results['passed'] = False
                        validation_results['errors'].append(f"Validation rule '{rule_name}' error: {str(e)}")
            
            self.logger.info(f"Validation completed for {table_name}: {'PASSED' if validation_results['passed'] else 'FAILED'}")
            return validation_results
        except Exception as e:
            self.logger.error(f"Error validating data for {table_name}: {str(e)}")
            validation_results['passed'] = False
            validation_results['errors'].append(f"Validation error: {str(e)}")
            return validation_results
    
    def load_data(self, df: pd.DataFrame, table_name: str, if_exists: str = 'replace', **kwargs) -> None:
        """Load data into the SQLite database"""
        try:
            df.to_sql(table_name, self.connection, if_exists=if_exists, index=False, **kwargs)
            self.logger.info(f"Loaded {len(df)} records into table: {table_name}")
        except Exception as e:
            self.logger.error(f"Error loading data to {table_name}: {str(e)}")
            raise
    
    def execute_sql(self, query: str) -> pd.DataFrame:
        """Execute SQL query and return results"""
        try:
            if query.strip().upper().startswith('SELECT'):
                result = pd.read_sql_query(query, self.connection)
                self.logger.info(f"Executed SELECT query, returned {len(result)} rows")
                return result
            else:
                cursor = self.connection.cursor()
                cursor.execute(query)
                self.connection.commit()
                affected_rows = cursor.rowcount
                self.logger.info(f"Executed SQL query, affected {affected_rows} rows")
                return pd.DataFrame()
        except Exception as e:
            self.logger.error(f"Error executing SQL: {str(e)}")
            raise
    
    def run_pipeline(self, pipeline_name: str, sources: List[str] = None) -> Dict[str, Any]:
        """Run the complete ETL pipeline"""
        run_id = None
        start_time = datetime.now()
        total_records = 0
        total_errors = 0
        pipeline_results = {}
        
        try:
            # Start ETL run
            cursor = self.connection.cursor()
            cursor.execute("""
                INSERT INTO etl_runs (pipeline_name, start_time, status, config) 
                VALUES (?, ?, 'RUNNING', ?)
            """, (pipeline_name, start_time, json.dumps(self.pipeline_config)))
            run_id = cursor.lastrowid
            self.connection.commit()
            
            self.logger.info(f"Starting ETL pipeline: {pipeline_name} (Run ID: {run_id})")
            
            # Determine sources to process
            if sources is None:
                sources = list(self.pipeline_config.get('sources', {}).keys())
            
            for source_name in sources:
                try:
                    self.logger.info(f"Processing source: {source_name}")
                    
                    # Extract
                    df = self.extract_data(source_name)
                    source_config = self.pipeline_config['sources'][source_name]
                    table_name = source_config.get('target_table', source_name)
                    
                    # Transform
                    df = self.transform_data(df, table_name)
                    
                    # Validate
                    validation_result = self.validate_data(df, table_name)
                    
                    if not validation_result['passed']:
                        self.logger.warning(f"Validation failed for {table_name}: {validation_result['errors']}")
                        total_errors += len(validation_result['errors'])
                    
                    # Load (even if validation fails, but log warnings)
                    load_params = source_config.get('load_params', {})
                    self.load_data(df, table_name, **load_params)
                    
                    total_records += len(df)
                    pipeline_results[source_name] = {
                        'records_processed': len(df),
                        'validation_passed': validation_result['passed'],
                        'validation_errors': validation_result['errors'],
                        'validation_warnings': validation_result['warnings']
                    }
                    
                except Exception as e:
                    self.logger.error(f"Error processing source {source_name}: {str(e)}")
                    total_errors += 1
                    pipeline_results[source_name] = {
                        'error': str(e),
                        'records_processed': 0
                    }
            
            # Complete ETL run
            end_time = datetime.now()
            status = 'COMPLETED' if total_errors == 0 else 'COMPLETED_WITH_ERRORS'
            
            cursor.execute("""
                UPDATE etl_runs 
                SET end_time = ?, status = ?, records_processed = ?, errors_count = ? 
                WHERE run_id = ?
            """, (end_time, status, total_records, total_errors, run_id))
            self.connection.commit()
            
            duration = (end_time - start_time).total_seconds()
            self.logger.info(f"ETL pipeline completed: {pipeline_name} in {duration:.2f}s")
            self.logger.info(f"Total records processed: {total_records}, Errors: {total_errors}")
            
            return {
                'run_id': run_id,
                'status': status,
                'duration_seconds': duration,
                'total_records': total_records,
                'total_errors': total_errors,
                'source_results': pipeline_results
            }
            
        except Exception as e:
            # Mark run as failed
            if run_id:
                cursor.execute("""
                    UPDATE etl_runs 
                    SET end_time = ?, status = 'FAILED', errors_count = ? 
                    WHERE run_id = ?
                """, (datetime.now(), total_errors + 1, run_id))
                self.connection.commit()
            
            self.logger.error(f"ETL pipeline failed: {pipeline_name} - {str(e)}")
            raise
    
    def get_run_history(self, limit: int = 10) -> pd.DataFrame:
        """Get ETL run history"""
        query = """
            SELECT run_id, pipeline_name, start_time, end_time, status, 
                   records_processed, errors_count,
                   ROUND((julianday(end_time) - julianday(start_time)) * 86400, 2) as duration_seconds
            FROM etl_runs 
            ORDER BY start_time DESC 
            LIMIT ?
        """
        return pd.read_sql_query(query, self.connection, params=[limit])
    
    def get_table_info(self) -> Dict[str, Any]:
        """Get information about all tables in the database"""
        # Get table names
        tables_query = "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'etl_%'"
        tables = pd.read_sql_query(tables_query, self.connection)
        
        table_info = {}
        for table_name in tables['name']:
            # Get row count
            count_query = f"SELECT COUNT(*) as count FROM `{table_name}`"
            count_result = pd.read_sql_query(count_query, self.connection)
            
            # Get column info
            pragma_query = f"PRAGMA table_info(`{table_name}`)"
            columns = pd.read_sql_query(pragma_query, self.connection)
            
            table_info[table_name] = {
                'row_count': count_result['count'].iloc[0],
                'columns': columns[['name', 'type', 'notnull']].to_dict('records')
            }
        
        return table_info
    
    def create_data_quality_report(self) -> Dict[str, Any]:
        """Generate a data quality report for all tables"""
        table_info = self.get_table_info()
        quality_report = {}
        
        for table_name, info in table_info.items():
            try:
                # Get data
                df = pd.read_sql_query(f"SELECT * FROM `{table_name}`", self.connection)
                
                # Calculate quality metrics
                null_counts = df.isnull().sum()
                duplicate_count = df.duplicated().sum()
                
                quality_metrics = {
                    'total_rows': len(df),
                    'total_columns': len(df.columns),
                    'null_values_by_column': null_counts.to_dict(),
                    'total_null_values': null_counts.sum(),
                    'null_percentage': round((null_counts.sum() / (len(df) * len(df.columns))) * 100, 2),
                    'duplicate_rows': duplicate_count,
                    'duplicate_percentage': round((duplicate_count / len(df)) * 100, 2) if len(df) > 0 else 0
                }
                
                # Add column-specific metrics
                column_metrics = {}
                for col in df.columns:
                    if pd.api.types.is_numeric_dtype(df[col]):
                        column_metrics[col] = {
                            'type': 'numeric',
                            'null_count': null_counts[col],
                            'unique_values': df[col].nunique(),
                            'min': df[col].min(),
                            'max': df[col].max(),
                            'mean': df[col].mean()
                        }
                    else:
                        column_metrics[col] = {
                            'type': 'text',
                            'null_count': null_counts[col],
                            'unique_values': df[col].nunique(),
                            'most_common': df[col].mode().iloc[0] if not df[col].mode().empty else None
                        }
                
                quality_metrics['column_metrics'] = column_metrics
                quality_report[table_name] = quality_metrics
                
            except Exception as e:
                quality_report[table_name] = {'error': str(e)}
        
        return quality_report
    
    def export_data(self, table_name: str, output_path: str, format: str = 'csv') -> None:
        """Export table data to file"""
        try:
            df = pd.read_sql_query(f"SELECT * FROM `{table_name}`", self.connection)
            
            if format.lower() == 'csv':
                df.to_csv(output_path, index=False)
            elif format.lower() == 'json':
                df.to_json(output_path, orient='records', indent=2)
            elif format.lower() == 'excel':
                df.to_excel(output_path, index=False)
            else:
                raise ValueError(f"Unsupported export format: {format}")
            
            self.logger.info(f"Exported {len(df)} records from {table_name} to {output_path}")
        except Exception as e:
            self.logger.error(f"Error exporting {table_name}: {str(e)}")
            raise
    
    def cleanup_old_runs(self, days: int = 30) -> int:
        """Remove ETL run records older than specified days"""
        cutoff_date = datetime.now() - timedelta(days=days)
        
        cursor = self.connection.cursor()
        
        # Delete old logs first (foreign key constraint)
        cursor.execute("""
            DELETE FROM etl_logs 
            WHERE run_id IN (
                SELECT run_id FROM etl_runs 
                WHERE start_time < ?
            )
        """, (cutoff_date,))
        
        # Delete old runs
        cursor.execute("DELETE FROM etl_runs WHERE start_time < ?", (cutoff_date,))
        
        deleted_count = cursor.rowcount
        self.connection.commit()
        
        self.logger.info(f"Cleaned up {deleted_count} old ETL run records")
        return deleted_count
    
    def close(self) -> None:
        """Close database connection"""
        if self.connection:
            self.connection.close()
            self.logger.info("ETL Pipeline database connection closed")
    
    def __enter__(self):
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

# Pre-built transformation functions
class ETLTransformations:
    @staticmethod
    def clean_text_columns(df: pd.DataFrame, columns: List[str] = None) -> pd.DataFrame:
        """Clean text columns by trimming whitespace and handling nulls"""
        if columns is None:
            columns = df.select_dtypes(include=['object']).columns
        
        for col in columns:
            if col in df.columns:
                df[col] = df[col].astype(str).str.strip().replace('nan', None)
        
        return df
    
    @staticmethod
    def normalize_dates(df: pd.DataFrame, date_columns: List[str], format: str = None) -> pd.DataFrame:
        """Normalize date columns to datetime format"""
        for col in date_columns:
            if col in df.columns:
                df[col] = pd.to_datetime(df[col], format=format, errors='coerce')
        
        return df
    
    @staticmethod
    def add_audit_columns(df: pd.DataFrame) -> pd.DataFrame:
        """Add audit columns for tracking"""
        df['etl_inserted_at'] = datetime.now()
        df['etl_source_file'] = 'unknown'
        return df
    
    @staticmethod
    def remove_duplicates(df: pd.DataFrame, subset: List[str] = None) -> pd.DataFrame:
        """Remove duplicate rows"""
        return df.drop_duplicates(subset=subset, keep='first')
    
    @staticmethod
    def fill_missing_values(df: pd.DataFrame, fill_strategy: Dict[str, Any]) -> pd.DataFrame:
        """Fill missing values based on strategy"""
        for col, strategy in fill_strategy.items():
            if col in df.columns:
                if strategy == 'mean' and pd.api.types.is_numeric_dtype(df[col]):
                    df[col].fillna(df[col].mean(), inplace=True)
                elif strategy == 'median' and pd.api.types.is_numeric_dtype(df[col]):
                    df[col].fillna(df[col].median(), inplace=True)
                elif strategy == 'mode':
                    mode_val = df[col].mode().iloc[0] if not df[col].mode().empty else None
                    df[col].fillna(mode_val, inplace=True)
                else:
                    df[col].fillna(strategy, inplace=True)
        
        return df

# Pre-built validation functions
class ETLValidations:
    @staticmethod
    def check_required_columns(required_columns: List[str]) -> Callable:
        """Check if required columns exist"""
        def validate(df: pd.DataFrame) -> Dict[str, Any]:
            missing_cols = [col for col in required_columns if col not in df.columns]
            return {
                'passed': len(missing_cols) == 0,
                'errors': [f"Missing required column: {col}" for col in missing_cols]
            }
        return validate
    
    @staticmethod
    def check_no_nulls(columns: List[str]) -> Callable:
        """Check for null values in specified columns"""
        def validate(df: pd.DataFrame) -> Dict[str, Any]:
            errors = []
            for col in columns:
                if col in df.columns and df[col].isnull().any():
                    null_count = df[col].isnull().sum()
                    errors.append(f"Column '{col}' has {null_count} null values")
            
            return {
                'passed': len(errors) == 0,
                'errors': errors
            }
        return validate
    
    @staticmethod
    def check_data_types(type_mapping: Dict[str, str]) -> Callable:
        """Check if columns have expected data types"""
        def validate(df: pd.DataFrame) -> Dict[str, Any]:
            errors = []
            for col, expected_type in type_mapping.items():
                if col in df.columns:
                    actual_type = str(df[col].dtype)
                    if expected_type.lower() not in actual_type.lower():
                        errors.append(f"Column '{col}' has type '{actual_type}', expected '{expected_type}'")
            
            return {
                'passed': len(errors) == 0,
                'errors': errors
            }
        return validate
    
    @staticmethod
    def check_min_rows(min_rows: int) -> Callable:
        """Check if DataFrame has minimum number of rows"""
        def validate(df: pd.DataFrame) -> Dict[str, Any]:
            passed = len(df) >= min_rows
            errors = [] if passed else [f"Dataset has {len(df)} rows, minimum required: {min_rows}"]
            
            return {
                'passed': passed,
                'errors': errors
            }
        return validate