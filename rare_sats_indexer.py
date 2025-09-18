#!/usr/bin/env python3
"""
Rare Satoshis Indexing Script
Generates and populates the rare_sats_master table with all categories of rare satoshis
"""

import psycopg2
import psycopg2.extras
from psycopg2 import sql
from bitcoinrpc.authproxy import AuthServiceProxy
from datetime import datetime, timedelta
from tqdm import tqdm
import logging
import time
from decimal import Decimal
import concurrent.futures
from typing import Dict, List, Tuple, Optional, Set
import sys

# Configuration
DB_CONFIG = {
    "dbname": "RareSats",
    "user": "postgres",
    "password": "pwd",
    "host": "localhost",
    "port": "5432"
}

RPC_CONFIG = {
    "rpc_user": "user",
    "rpc_password": "pwd",
    "rpc_host": "127.0.0.1",
    "rpc_port": 8332
}

# Bitcoin constants
BLOCKS_PER_HALVING = 210_000
BLOCKS_PER_DIFFICULTY_ADJUSTMENT = 2016
MAX_SUPPLY = 2_100_000_000_000_000  # 21 million BTC in satoshis
BATCH_SIZE = 10000
MAX_WORKERS = 16

# Special blocks
NAKAMOTO_BLOCKS = {9, 286, 688, 877, 1760, 1916, 2459, 2485, 3479, 5326, 9443, 9925, 
                   10645, 14450, 15625, 15817, 19093, 23014, 28593, 29097}

HAL_FINNEY_BLOCKS_OLD = {78, 235, 361, 372, 413, 419, 490, 528, 567, 651, 685, 707, 720, 728, 
                      752, 777, 803, 819, 842, 869, 958, 966, 1018, 1042, 1063, 1094, 1107, 
                      1143, 1153, 1195, 1214, 1233, 1245, 1316, 1376, 1425, 1440, 1471, 1486, 
                      1525, 1565, 1614, 1701, 1912, 2509, 2514, 2599, 2772, 2862, 2920, 2995, 
                      3004, 3023, 3165, 3202, 3223, 3280, 3306, 3390, 3407, 3462, 3506, 3530, 
                      3573, 3644, 3665, 4104, 4117, 4228, 4252, 4347, 4431, 4434, 4469, 4650, 
                      4683, 4767, 4825, 4843, 4848, 4883, 4930, 4935, 4952, 5067, 5139, 5211, 
                      5278, 5320, 5406, 5428, 6930, 6949, 6963, 7116, 7184, 7204, 7206, 7361, 
                      7477, 7569, 7578, 7580, 7636, 7745, 7828, 7915, 8089, 8177, 8397, 8415, 
                      8426, 8645, 8654, 8808, 8869, 8903, 8932, 8967, 8968, 8970, 9024, 9026, 
                      9103, 9186, 9212, 9251}

HAL_FINNEY_BLOCKS = {78, 235, 361, 372, 413, 419, 490, 528, 567, 651, 685, 707, 720, 728, 752, 777, 803, 819, 842, 869, 958, 966, 1018, 1042, 1063, 1094, 1107, 1143, 1153, 1195, 1214, 1233, 1245, 1316, 1376, 1425, 1440, 1471, 1486, 1525, 1565, 1614, 1701, 1912, 2509, 2514, 2599, 2772, 2862, 2920, 2995, 3004, 3023, 3165, 3202, 3223, 3280, 3306, 3390, 3407, 3462, 3506, 3530, 3573, 3644, 3665, 4104, 4117, 4228, 4252, 4347, 4431, 4434, 4469, 4650, 4683, 4767, 4825, 4843, 4848, 4883, 4930, 4935, 4952, 5067, 5139, 5211, 5278, 5320, 5406, 5428, 6930, 6949, 6963, 7116, 7184, 7204, 7206, 7361, 7477, 7569, 7578, 7580, 7636, 7745, 7828, 7915, 8089, 8177, 8397, 8415, 8426, 8645, 8654, 8808, 8869, 8903, 8932, 8967, 8968, 8970, 9024, 9026, 9103, 9186, 9212, 9251}



# Logging configuration
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler("rare_sats_indexer.log", encoding='utf-8'),
        logging.StreamHandler()
    ]
)

class BitcoinNodeConnection:
    """Bitcoin node connection management with automatic reconnection"""
    
    def __init__(self):
        self.rpc = None
        self.last_connection_time = None
        self.connection_count = 0
        self.blocks_since_check = 0
        self.check_interval = 1000  # Check connection every 1000 blocks
        self.connect()
    
    def connect(self):
        """Establishes connection to the Bitcoin node"""
        max_retries = 3
        retry_delay = 5
        
        for attempt in range(max_retries):
            try:
                self.rpc = AuthServiceProxy(
                    f"http://{RPC_CONFIG['rpc_user']}:{RPC_CONFIG['rpc_password']}@"
                    f"{RPC_CONFIG['rpc_host']}:{RPC_CONFIG['rpc_port']}",
                    timeout=120  # 2 minute timeout
                )
                # Connection test
                test = self.rpc.getblockcount()
                self.last_connection_time = time.time()
                self.connection_count += 1
                self.blocks_since_check = 0
                logging.info(f"Bitcoin node connection established (connection #{self.connection_count})")
                return True
            except Exception as e:
                logging.error(f"Attempt {attempt + 1}/{max_retries} - Connection error: {e}")
                if attempt < max_retries - 1:
                    logging.info(f"Retrying in {retry_delay} seconds...")
                    time.sleep(retry_delay)
        
        raise Exception("Unable to establish connection to Bitcoin node")
    
    def ensure_connection(self):
        """Checks connection periodically (not every time)"""
        self.blocks_since_check += 1
        
        # Check only every X blocks
        if self.blocks_since_check >= self.check_interval:
            self.blocks_since_check = 0
            try:
                self.rpc.getblockcount()
                logging.debug(f"Connection verified OK after {self.check_interval} blocks")
            except Exception as e:
                logging.warning(f"Connection lost: {e}")
                logging.info("Automatic reconnection...")
                self.connect()
    
    def get_block_info(self, height: int) -> Dict:
        """Retrieves block information with automatic reconnection management"""
        # Don't try if we know the block doesn't exist
        if hasattr(self, 'max_height') and height > self.max_height:
            return None
        
        # Periodic check (not every block)
        if height % self.check_interval == 0:
            self.ensure_connection()
        
        max_retries = 2
        last_error = None
        
        for attempt in range(max_retries):
            try:
                # Retrieve the block
                block_hash = self.rpc.getblockhash(height)
                block_data = self.rpc.getblock(block_hash, 1)  # Verbosity 1
                return block_data
                
            except Exception as e:
                last_error = str(e)
                
                # If it's a future block, no point retrying
                if "Block height out of range" in last_error:
                    return None
                
                # Pour les autres erreurs, une seule reconnexion
                if attempt == 0:
                    logging.debug(f"Erreur bloc {height}: {last_error}")
                    logging.info("Attempting reconnection...")
                    
                    # Wait 5 seconds and recreate connection
                    time.sleep(5)
                    try:
                        self.connect()
                    except:
                        pass  # Will retry next time
        
        # After attempts
        logging.debug(f"Unable to retrieve block {height}: {last_error}")
        return None
    
    def get_coinbase_reward(self, height: int, use_theoretical: bool = True) -> Decimal:
        """
        Retrieves the coinbase reward of a block

        Args:
            height: Block height
            use_theoretical: If True, uses theoretical reward (without fees)
                           If False, uses real reward (with fees)
        """
        if use_theoretical:
            # Use pure theoretical reward (without fees)
            return self.calculate_theoretical_reward(height)
        
        try:
            # Retrieve real reward including fees
            block_data = self.get_block_info(height)
            if block_data and 'tx' in block_data and len(block_data['tx']) > 0:
                coinbase_tx = block_data['tx'][0]
                total_output = Decimal(0)
                for vout in coinbase_tx['vout']:
                    total_output += Decimal(str(vout['value']))
                return total_output
            return self.calculate_theoretical_reward(height)
        except Exception:
            return self.calculate_theoretical_reward(height)
    
    def calculate_theoretical_reward(self, height: int) -> Decimal:
        """Calculates the theoretical reward of a block"""
        halvings = height // BLOCKS_PER_HALVING
        return Decimal(50) / (Decimal(2) ** halvings)
    """Bitcoin node connection management with automatic reconnection"""
    
    def __init__(self):
        self.rpc = None
        self.last_connection_time = None
        self.connection_count = 0
        self.max_connection_age = 3600  # Renew connection every hour
        self.connect()
    
    def connect(self):
        """Establishes connection to the Bitcoin node"""
        max_retries = 5
        retry_delay = 10
        
        for attempt in range(max_retries):
            try:
                self.rpc = AuthServiceProxy(
                    f"http://{RPC_CONFIG['rpc_user']}:{RPC_CONFIG['rpc_password']}@"
                    f"{RPC_CONFIG['rpc_host']}:{RPC_CONFIG['rpc_port']}",
                    timeout=120  # 2 minute timeout
                )
                # Connection test
                test = self.rpc.getblockcount()
                self.last_connection_time = time.time()
                self.connection_count += 1
                logging.info(f"Bitcoin node connection established (connection #{self.connection_count})")
                return True
            except Exception as e:
                logging.error(f"Attempt {attempt + 1}/{max_retries} - Connection error: {e}")
                if attempt < max_retries - 1:
                    logging.info(f"Retrying in {retry_delay} seconds...")
                    time.sleep(retry_delay)
                    retry_delay *= 2  # Exponential backoff
        
        raise Exception("Unable to establish connection to Bitcoin node")
    
    def ensure_connection(self):
        """Checks and renews connection if necessary"""
        # Renew if connection is too old
        if self.last_connection_time and time.time() - self.last_connection_time > self.max_connection_age:
            logging.info("Preventive connection renewal (maximum age reached)")
            self.connect()
            return
        
        # Test the connection
        try:
            self.rpc.getblockcount()
        except Exception as e:
            logging.warning(f"Connexion perdue: {e}")
            logging.info("Attempting reconnection...")
            self.connect()
    
    def get_block_info(self, height: int) -> Dict:
        """Retrieves block information with automatic reconnection management"""
        # Don't try if we know the block doesn't exist
        if hasattr(self, 'max_height') and height > self.max_height:
            return None
        
        max_retries = 3
        last_error = None
        
        for attempt in range(max_retries):
            try:
                # Check/renew connection before each attempt
                self.ensure_connection()
                
                # Retrieve the block
                block_hash = self.rpc.getblockhash(height)
                block_data = self.rpc.getblock(block_hash, 1)  # Verbosity 1
                return block_data
                
            except Exception as e:
                last_error = str(e)
                
                # If it's a future block, no point retrying
                if "Block height out of range" in last_error:
                    return None
                
                # For other errors, force a reconnection
                if attempt < max_retries - 1:
                    logging.debug(f"Block {height} error (attempt {attempt + 1}/{max_retries}): {last_error}")
                    
                    # Wait a bit before retrying
                    time.sleep(2 * (attempt + 1))  # 2s, 4s, 6s
                    
                    # Force a new connection
                    try:
                        self.connect()
                    except:
                        pass  # Will retry next time
        
        # After all attempts
        logging.debug(f"Unable to retrieve block {height} after {max_retries} attempts: {last_error}")
        return None
    
    def get_coinbase_reward(self, height: int, use_theoretical: bool = True) -> Decimal:
        """
        Retrieves the coinbase reward of a block

        Args:
            height: Block height
            use_theoretical: If True, uses theoretical reward (without fees)
                           If False, uses real reward (with fees)
        """
        if use_theoretical:
            # Use pure theoretical reward (without fees)
            return self.calculate_theoretical_reward(height)
        
        try:
            # Retrieve real reward including fees
            block_data = self.get_block_info(height)
            if block_data and 'tx' in block_data and len(block_data['tx']) > 0:
                coinbase_tx = block_data['tx'][0]
                total_output = Decimal(0)
                for vout in coinbase_tx['vout']:
                    total_output += Decimal(str(vout['value']))
                return total_output
            return self.calculate_theoretical_reward(height)
        except Exception:
            return self.calculate_theoretical_reward(height)
    
    def calculate_theoretical_reward(self, height: int) -> Decimal:
        """Calculates the theoretical reward of a block"""
        halvings = height // BLOCKS_PER_HALVING
        return Decimal(50) / (Decimal(2) ** halvings)

class SatoshiCalculator:
    """Calculates satoshi ranges and their properties"""
    
    @staticmethod
    def is_palindrome(n: int) -> bool:
        """Checks if a number is a palindrome"""
        s = str(n)
        return s == s[::-1]
    
    @staticmethod
    def count_consecutive_digits(n: int, digit: str) -> int:
        """Counts the maximum number of consecutive digits"""
        s = str(n)
        max_count = current_count = 0
        
        for char in s:
            if char == digit:
                current_count += 1
                max_count = max(max_count, current_count)
            else:
                current_count = 0
        
        return max_count
    
    @staticmethod
    def count_trilling(n: int) -> int:
        """Counts the maximum number of consecutive identical digits"""
        s = str(n)
        if not s:
            return 0
        
        max_count = 1
        current_count = 1
        
        for i in range(1, len(s)):
            if s[i] == s[i-1]:
                current_count += 1
                max_count = max(max_count, current_count)
            else:
                current_count = 1
        
        return max_count
    
    @staticmethod
    def is_prime(n: int) -> bool:
        """Checks if a number is prime (optimized for small numbers)"""
        if n < 2:
            return False
        if n == 2:
            return True
        if n % 2 == 0:
            return False
        
        for i in range(3, int(n**0.5) + 1, 2):
            if n % i == 0:
                return False
        return True
    
    @staticmethod
    def is_fibonacci(n: int) -> bool:
        """Checks if a number belongs to the Fibonacci sequence"""
        def is_perfect_square(x):
            root = int(x**0.5)
            return root * root == x
        
        # A number is Fibonacci if one of (5*n^2 + 4) or (5*n^2 - 4) is a perfect square
        return is_perfect_square(5 * n * n + 4) or is_perfect_square(5 * n * n - 4)

class RareSatsIndexer:
    """Main class for rare satoshis indexing"""
    
    def __init__(self):
        self.conn = None
        self.bitcoin = BitcoinNodeConnection()
        self.calculator = SatoshiCalculator()
        self.connect_db()
    
    def connect_db(self):
        """Connection to PostgreSQL database"""
        try:
            # Add client encoding to avoid encoding issues
            self.conn = psycopg2.connect(
                **DB_CONFIG,
                client_encoding='utf8'
            )
            self.conn.autocommit = False
            logging.info("Database connection established")
        except Exception as e:
            logging.error(f"Database connection error: {e}")
            raise
    
    def connect_db(self):
        """Connection to PostgreSQL database"""
        try:
            # Add client encoding to avoid encoding issues
            self.conn = psycopg2.connect(
                **DB_CONFIG,
                client_encoding='utf8'
            )
            self.conn.autocommit = False
            logging.info("Database connection established")
        except Exception as e:
            logging.error(f"Database connection error: {e}")
            raise
    
    def get_last_processed_block(self):
        """Retrieves the last processed block in the database"""
        try:
            with self.conn.cursor() as cur:
                cur.execute("""
                    SELECT MAX(creation_block_id) 
                    FROM rare_sats_master
                """)
                result = cur.fetchone()
                if result and result[0]:
                    return result[0]
        except Exception as e:
            logging.info(f"No existing data or error: {e}")
        return -1
        """Connection to PostgreSQL database"""
        try:
            # Add client encoding to avoid encoding issues
            self.conn = psycopg2.connect(
                **DB_CONFIG,
                client_encoding='utf8'
            )
            self.conn.autocommit = False
            logging.info("Database connection established")
        except Exception as e:
            logging.error(f"Database connection error: {e}")
            raise
    
    def create_table(self):
        """Creates the rare_sats_master table if it doesn't exist"""
        create_table_sql = """
        CREATE TABLE IF NOT EXISTS public.rare_sats_master (
            sat_number bigint NOT NULL,
            trilling smallint,
            zero_count smallint,
            nine_count smallint,
            creation_block_id integer NOT NULL,
            creation_date date NOT NULL,
            creation_block_node_synchro_flag boolean NOT NULL DEFAULT false,
            last_txid text COLLATE pg_catalog."default",
            last_block_height integer,
            last_vout_index integer,
            last_position_in_vout bigint,
            last_address text COLLATE pg_catalog."default",
            last_value_sats bigint,
            last_has_inscription boolean,
            ever_had_inscription boolean,
            is_alpha_flag boolean NOT NULL DEFAULT false,
            is_uncommon_flag boolean NOT NULL DEFAULT false,
            is_omega_flag boolean NOT NULL DEFAULT false,
            is_blackuncommon_flag boolean NOT NULL DEFAULT false,
            is_palindrome_flag boolean NOT NULL DEFAULT false,
            is_epic_flag boolean NOT NULL DEFAULT false,
            is_rare_flag boolean NOT NULL DEFAULT false,
            is_1d_flag boolean NOT NULL DEFAULT false,
            is_2d_flag boolean NOT NULL DEFAULT false,
            is_3d_flag boolean NOT NULL DEFAULT false,
            is_tesla_flag boolean NOT NULL DEFAULT false,
            is_perfectpalinception_flag boolean NOT NULL DEFAULT false,
            is_uniformpalinception_flag boolean NOT NULL DEFAULT false,
            is_paliblock_flag boolean NOT NULL DEFAULT false,
            is_sequencepali_flag boolean NOT NULL DEFAULT false,
            is_nakamoto_flag boolean NOT NULL DEFAULT false,
            is_halfinney_flag boolean NOT NULL DEFAULT false,
            is_pizza_flag boolean NOT NULL DEFAULT false,
            is_silkroad_flag boolean NOT NULL DEFAULT false,
            is_jpeg_flag boolean NOT NULL DEFAULT false,
            is_hitman_flag boolean NOT NULL DEFAULT false,
            is_trump_flag boolean NOT NULL DEFAULT false,
            is_prime_flag boolean NOT NULL DEFAULT false,
            is_vintage_flag boolean NOT NULL DEFAULT false,
            is_nova_flag boolean NOT NULL DEFAULT false,
            is_block9450_flag boolean NOT NULL DEFAULT false,
            is_block9_flag boolean NOT NULL DEFAULT false,
            is_block666_flag boolean NOT NULL DEFAULT false,
            is_block78_flag boolean NOT NULL DEFAULT false,
            is_block286_flag boolean NOT NULL DEFAULT false,
            is_fibonacci_flag boolean NOT NULL DEFAULT false,
            is_rodamorname_flag boolean NOT NULL DEFAULT false,
            is_legacy_flag boolean NOT NULL DEFAULT false,
            CONSTRAINT rare_sats_master_pkey PRIMARY KEY (sat_number)
        );
        """
        
        with self.conn.cursor() as cur:
            # Create table without partitioning to avoid memory issues
            cur.execute(create_table_sql)
            self.conn.commit()
            logging.info("Table rare_sats_master created successfully")
    
    def calculate_block_ranges(self) -> List[Tuple]:
        """Calculates satoshi ranges for each block up to 21M BTC"""
        ranges = []
        current_sat = 0
        block_height = 0
        total_btc_mined = Decimal(0)
        
        # Get current height to know which blocks are real
        try:
            current_chain_height = self.bitcoin.rpc.getblockcount()
            logging.info(f"Current blockchain height: {current_chain_height}")
        except:
            current_chain_height = 870_000
            logging.warning(f"Unable to retrieve height, using {current_chain_height}")
        
        # Store max height to avoid unnecessary requests
        self.bitcoin.max_height = current_chain_height
        
        logging.info("Calculating satoshi ranges for all blocks (past, present and future)")
        logging.info("Stopping when 21M BTC are reached...")
        
        # Statistics for monitoring
        blocks_with_real_data = 0
        blocks_estimated = 0
        last_successful_block = -1
        last_successful_block_time = None  # Date of last synchronized block
        stop_trying_node = False  # Flag to stop trying the node
        
        with tqdm(total=21_000_000, desc="BTC mined") as pbar:
            while total_btc_mined < Decimal(21_000_000):
                # For existing blocks, try to retrieve real data
                if block_height <= current_chain_height and not stop_trying_node:
                    block_info = self.bitcoin.get_block_info(block_height)
                    
                    if block_info:
                        block_time = datetime.fromtimestamp(block_info['time'])
                        node_synced = True
                        blocks_with_real_data += 1
                        last_successful_block = block_height
                        last_successful_block_time = block_time
                        
                        # Progress log for real data
                        if block_height % 10000 == 0:
                            logging.info(f"Block {block_height}: real data retrieved from node")
                    else:
                        # If we fail on a block that should exist
                        if block_height <= current_chain_height:
                            # Check if we've reached the real limit of the node
                            if last_successful_block > 0 and block_height - last_successful_block > 100:
                                logging.warning(f"Node seems to have reached its limit at block {last_successful_block}")
                                logging.info(f"Stopping node requests, switching to estimation mode for following blocks")
                                stop_trying_node = True
                                current_chain_height = last_successful_block
                        
                        # Estimation
                        genesis_time = datetime(2009, 1, 3)
                        minutes_per_block = 10
                        if block_height > 210000:
                            minutes_per_block = 9.5
                        block_time = genesis_time + timedelta(minutes=minutes_per_block * block_height)
                        node_synced = False
                        blocks_estimated += 1
                else:
                    # Future blocks or after node limit - estimation based on last known block
                    if last_successful_block_time and last_successful_block > 0:
                        # Estimation from last synchronized block
                        blocks_since_last_sync = block_height - last_successful_block
                        minutes_per_block = 10  # Bitcoin theoretical average
                        block_time = last_successful_block_time + timedelta(minutes=minutes_per_block * blocks_since_last_sync)
                    else:
                        # Fallback to genesis estimation if no synchronized block
                        genesis_time = datetime(2009, 1, 3)
                        minutes_per_block = 10
                        if block_height > 210000:
                            minutes_per_block = 9.5
                        block_time = genesis_time + timedelta(minutes=minutes_per_block * block_height)
                    node_synced = False
                    blocks_estimated += 1
                
                # Calculate theoretical reward
                reward_btc = self.bitcoin.calculate_theoretical_reward(block_height)
                
                # Check if we exceed 21M BTC
                if total_btc_mined + reward_btc > Decimal(21_000_000):
                    reward_btc = Decimal(21_000_000) - total_btc_mined
                    logging.info(f"Last reward adjusted to {reward_btc} BTC at block {block_height}")
                
                reward_sats = int(reward_btc * 100_000_000)
                
                if reward_sats <= 0:
                    logging.info(f"End of mining reached at block {block_height-1}")
                    break
                
                end_sat = current_sat + reward_sats - 1
                
                ranges.append((
                    block_height,
                    current_sat,
                    end_sat,
                    block_time.date(),
                    node_synced,
                    reward_sats
                ))
                
                current_sat = end_sat + 1
                total_btc_mined += reward_btc
                block_height += 1
                
                pbar.update(float(reward_btc))
                pbar.set_postfix({'Bloc': block_height, 'Total_BTC': f"{total_btc_mined:.8f}"})
                
                if block_height % 210_000 == 0:
                    logging.info(f"Halving at block {block_height}: {total_btc_mined:.8f} BTC mined, "
                               f"new reward: {self.bitcoin.calculate_theoretical_reward(block_height)} BTC")
        
        logging.info(f"Calculation completed:")
        logging.info(f"  - Blocs: {len(ranges)}")
        logging.info(f"  - Total BTC: {total_btc_mined:.8f}")
        logging.info(f"  - Total Satoshis: {current_sat:,}")
        logging.info(f"  - Last block: {block_height-1}")
        logging.info(f"  - Blocks with real data: {blocks_with_real_data}")
        logging.info(f"  - Estimated blocks: {blocks_estimated}")
        logging.info(f"  - Last synchronized block: {last_successful_block}")
        
        if last_successful_block < current_chain_height:
            logging.warning(f"WARNING: Incomplete synchronization! Last synchronized block: {last_successful_block}, "
                          f"announced height: {current_chain_height}")
        
        return ranges
        """Calculates satoshi ranges for each block up to 21M BTC"""
        ranges = []
        current_sat = 0
        block_height = 0
        total_btc_mined = Decimal(0)
        
        # Get current height to know which blocks are real
        try:
            current_chain_height = self.bitcoin.rpc.getblockcount()
            logging.info(f"Current blockchain height: {current_chain_height}")
        except:
            current_chain_height = 870_000
            logging.warning(f"Unable to retrieve height, using {current_chain_height}")
        
        logging.info("Calculating satoshi ranges for all blocks (past, present and future)")
        logging.info("Stopping when 21M BTC are reached...")
        
        # Statistics for monitoring
        blocks_with_real_data = 0
        blocks_estimated = 0
        last_successful_block = -1
        
        with tqdm(total=21_000_000, desc="BTC mined") as pbar:
            while total_btc_mined < Decimal(21_000_000):
                # For existing blocks, try to retrieve real data
                if block_height <= current_chain_height:
                    block_info = self.bitcoin.get_block_info(block_height)
                    
                    if block_info:
                        block_time = datetime.fromtimestamp(block_info['time'])
                        node_synced = True
                        blocks_with_real_data += 1
                        last_successful_block = block_height
                        last_successful_block_time = block_time
                        
                        # Progress log for real data
                        if block_height % 10000 == 0:
                            logging.info(f"Block {block_height}: real data retrieved from node")
                    else:
                        # Estimation if node doesn't respond
                        if block_height <= current_chain_height:
                            logging.warning(f"Block {block_height}: node retrieval failed, using estimation")
                        
                        genesis_time = datetime(2009, 1, 3)
                        # Better estimation based on halvings
                        minutes_per_block = 10
                        if block_height > 210000:
                            # Adjustment to account for network acceleration
                            minutes_per_block = 9.5
                        block_time = genesis_time + timedelta(minutes=minutes_per_block * block_height)
                        node_synced = False
                        blocks_estimated += 1
                else:
                    # Blocs futurs - estimation
                    genesis_time = datetime(2009, 1, 3)
                    block_time = genesis_time + timedelta(minutes=10 * block_height)
                    node_synced = False
                    blocks_estimated += 1
                
                # Calculate theoretical reward
                reward_btc = self.bitcoin.calculate_theoretical_reward(block_height)
                
                # Check if we exceed 21M BTC
                if total_btc_mined + reward_btc > Decimal(21_000_000):
                    reward_btc = Decimal(21_000_000) - total_btc_mined
                    logging.info(f"Last reward adjusted to {reward_btc} BTC at block {block_height}")
                
                reward_sats = int(reward_btc * 100_000_000)
                
                if reward_sats <= 0:
                    logging.info(f"End of mining reached at block {block_height-1}")
                    break
                
                end_sat = current_sat + reward_sats - 1
                
                ranges.append((
                    block_height,
                    current_sat,
                    end_sat,
                    block_time.date(),
                    node_synced,
                    reward_sats
                ))
                
                current_sat = end_sat + 1
                total_btc_mined += reward_btc
                block_height += 1
                
                pbar.update(float(reward_btc))
                pbar.set_postfix({'Bloc': block_height, 'Total_BTC': f"{total_btc_mined:.8f}"})
                
                if block_height % 210_000 == 0:
                    logging.info(f"Halving at block {block_height}: {total_btc_mined:.8f} BTC mined, "
                               f"new reward: {self.bitcoin.calculate_theoretical_reward(block_height)} BTC")
        
        logging.info(f"Calculation completed:")
        logging.info(f"  - Blocs: {len(ranges)}")
        logging.info(f"  - Total BTC: {total_btc_mined:.8f}")
        logging.info(f"  - Total Satoshis: {current_sat:,}")
        logging.info(f"  - Last block: {block_height-1}")
        logging.info(f"  - Blocks with real data: {blocks_with_real_data}")
        logging.info(f"  - Estimated blocks: {blocks_estimated}")
        logging.info(f"  - Last synchronized block: {last_successful_block}")
        
        if last_successful_block < current_chain_height:
            logging.warning(f"WARNING: Incomplete synchronization! Last synchronized block: {last_successful_block}, "
                          f"current height: {current_chain_height}")
        
        return ranges
    
    def is_perfect_palinception(self, n: int) -> bool:
        """Checks if a palindrome is a perfect palinception"""
        s = str(n)
        if not self.calculator.is_palindrome(n):
            return False
        
        for i in range(2, len(s) // 2 + 1):
            if len(s) % i == 0:
                subsequence = s[:i]
                if subsequence == subsequence[::-1] and s == subsequence * (len(s) // i):
                    return True
        return False
    
    def is_uniform_palinception(self, n: int) -> bool:
        """Checks if a number is a uniform palinception"""
        s = str(n)
        for i in range(3, len(s) // 2 + 1):
            if len(s) % i == 0:
                subsequences = [s[j:j+i] for j in range(0, len(s), i)]
                if all(seq == seq[::-1] for seq in subsequences):
                    return True
        return False
    
    def is_sequence_pali_old(self, n: int) -> bool:
        """Checks if a palindrome has a sequence of 3 identical digits at the center"""
        s = str(n)
        if len(s) < 5:
            return False
        
        center = len(s) // 2
        if len(s) % 2 == 1:  # Longueur impaire
            if center >= 1 and s[center-1] == s[center] == s[center+1]:
                return True
        else:  # Longueur paire
            if center >= 2 and s[center-2] == s[center-1] == s[center]:
                return True
            if center < len(s) - 1 and s[center-1] == s[center] == s[center+1]:
                return True
        
        return False

    def is_sequence_pali(self, n: int) -> bool:
        """Checks if a palindrome contains 3 consecutive identical digits anywhere in its sequence."""
        s = str(n)
        # We traverse the string up to the second-to-last character
        for i in range(len(s) - 2):
            if s[i] == s[i+1] == s[i+2]:
                return True
        return False        
    
    def analyze_satoshi(self, sat_number: int, block_height: int) -> Dict:
        """Complete analysis of a satoshi to determine its categories"""
        s = str(sat_number)
        unique_digits = len(set(s))
        
        result = {
            'sat_number': sat_number,
            'trilling': self.calculator.count_trilling(sat_number),
            'zero_count': self.calculator.count_consecutive_digits(sat_number, '0'),
            'nine_count': self.calculator.count_consecutive_digits(sat_number, '9'),
            'creation_block_id': block_height,
            
            # Main categories - DO NOT define here, will be defined in run()
            'is_palindrome_flag': False,
            'is_uncommon_flag': False,
            'is_blackuncommon_flag': False,
            'is_alpha_flag': False,
            'is_omega_flag': False,
            'is_epic_flag': False,
            'is_rare_flag': False,
            
            # Sub-categories based on the satoshi itself
            'is_1d_flag': unique_digits == 1,
            'is_2d_flag': unique_digits == 2,
            'is_3d_flag': unique_digits == 3,
            'is_tesla_flag': all(c in '369' for c in s) and len(set(s) & {'3', '6', '9'}) == 3,
            'is_perfectpalinception_flag': False,
            'is_uniformpalinception_flag': False,
            'is_paliblock_flag': self.calculator.is_palindrome(block_height),
            'is_sequencepali_flag': False,
            'is_nakamoto_flag': block_height in NAKAMOTO_BLOCKS,
            'is_halfinney_flag': block_height in HAL_FINNEY_BLOCKS,
            'is_pizza_flag': False,
            'is_silkroad_flag': False,
            'is_jpeg_flag': False,
            'is_hitman_flag': False,
            'is_trump_flag': False,
            'is_prime_flag': self.calculator.is_prime(sat_number) if sat_number < 1000000 else False,
            'is_vintage_flag': block_height < 1000,
            'is_nova_flag': len(s) >= 16,
            'is_block9450_flag': block_height == 9 and s.startswith('450'),
            'is_block9_flag': block_height == 9,
            'is_block666_flag': block_height == 666,
            'is_block78_flag': block_height == 78,
            'is_block286_flag': block_height == 286,
            'is_fibonacci_flag': self.calculator.is_fibonacci(sat_number) if sat_number < 1000000 else False,
            'is_rodamorname_flag': False,
            'is_legacy_flag': False
        }
        
        # Additional checks for palindromes only
        if self.calculator.is_palindrome(sat_number):
            result['is_perfectpalinception_flag'] = self.is_perfect_palinception(sat_number)
            result['is_uniformpalinception_flag'] = self.is_uniform_palinception(sat_number)
            result['is_sequencepali_flag'] = self.is_sequence_pali(sat_number)
        
        return result
    
    def process_block_range(self, block_data: Tuple) -> List[Dict]:
        """Processes a satoshi range for a block"""
        block_height, start_sat, end_sat, block_date, node_synced, reward_sats = block_data
        rare_sats = []
        
        # First satoshi of the block (Uncommon)
        if start_sat <= MAX_SUPPLY:
            sat_data = self.analyze_satoshi(start_sat, block_height)
            sat_data['is_uncommon_flag'] = True
            sat_data['creation_date'] = block_date
            sat_data['creation_block_node_synchro_flag'] = node_synced
            rare_sats.append(sat_data)
        
        # Last satoshi of the block (Black Uncommon)
        if end_sat <= MAX_SUPPLY:
            sat_data = self.analyze_satoshi(end_sat, block_height)
            sat_data['is_blackuncommon_flag'] = True
            sat_data['creation_date'] = block_date
            sat_data['creation_block_node_synchro_flag'] = node_synced
            rare_sats.append(sat_data)
        
        # Alpha sats (multiples de 100 millions)
        first_alpha = ((start_sat + 99_999_999) // 100_000_000) * 100_000_000
        current_alpha = first_alpha
        while current_alpha <= end_sat and current_alpha <= MAX_SUPPLY:
            if current_alpha != start_sat and current_alpha != end_sat:  # Avoid duplicates
                sat_data = self.analyze_satoshi(current_alpha, block_height)
                sat_data['creation_date'] = block_date
                sat_data['creation_block_node_synchro_flag'] = node_synced
                rare_sats.append(sat_data)
            current_alpha += 100_000_000
        
        # Omega sats (fin de bitcoin: 99,999,999, 199,999,999, etc.)
        first_omega = ((start_sat + 99_999_999) // 100_000_000) * 100_000_000 - 1
        if first_omega < start_sat:
            first_omega += 100_000_000
        
        current_omega = first_omega
        while current_omega <= end_sat and current_omega <= MAX_SUPPLY:
            if current_omega >= start_sat and current_omega != start_sat and current_omega != end_sat:
                sat_data = self.analyze_satoshi(current_omega, block_height)
                sat_data['creation_date'] = block_date
                sat_data['creation_block_node_synchro_flag'] = node_synced
                rare_sats.append(sat_data)
            current_omega += 100_000_000
        
        # Optimization: Only generate palindromes for small blocks
        # or limit palindrome length for large numbers
        if block_height < 100000:  # Pour les premiers blocs seulement
            max_palindrome_length = 17
        elif block_height < 500000:
            max_palindrome_length = 12
        else:
            max_palindrome_length = 10  # Limit for recent blocks
        
        # Palindromes in this range (optimized)
        for length in range(1, min(max_palindrome_length + 1, 18)):
            palindromes = self.generate_palindromes_in_range(length, start_sat, end_sat)
            for pal in palindromes:
                if pal not in {s['sat_number'] for s in rare_sats}:  # Avoid duplicates
                    sat_data = self.analyze_satoshi(pal, block_height)
                    sat_data['creation_date'] = block_date
                    sat_data['creation_block_node_synchro_flag'] = node_synced
                    rare_sats.append(sat_data)
        
        return rare_sats
    
    def generate_palindromes_in_range(self, length: int, start: int, end: int) -> List[int]:
        """Generates all palindromes of a given length in a range"""
        palindromes = []
        
        if length == 1:
            for i in range(10):
                if start <= i <= end:
                    palindromes.append(i)
        elif length % 2 == 0:  # Even length
            half_len = length // 2
            for i in range(10**(half_len-1), 10**half_len):
                s = str(i)
                pal = int(s + s[::-1])
                if start <= pal <= end:
                    palindromes.append(pal)
                elif pal > end:
                    break
        else:  # Odd length
            half_len = (length - 1) // 2
            start_range = 10**(half_len-1) if half_len > 0 else 0
            for i in range(start_range, 10**half_len):
                s = str(i) if i > 0 else ""
                for middle in range(10):
                    pal = int(s + str(middle) + s[::-1]) if s else middle
                    if start <= pal <= end:
                        palindromes.append(pal)
                    elif pal > end:
                        break
        
        return palindromes
    
    def insert_batch(self, sats_data: List[Dict]):
        """Inserts a batch of satoshis into the database"""
        if not sats_data:
            return
        
        insert_sql = """
        INSERT INTO rare_sats_master (
            sat_number, trilling, zero_count, nine_count, creation_block_id,
            creation_date, creation_block_node_synchro_flag,
            is_alpha_flag, is_uncommon_flag, is_omega_flag, is_blackuncommon_flag,
            is_palindrome_flag, is_epic_flag, is_rare_flag,
            is_1d_flag, is_2d_flag, is_3d_flag, is_tesla_flag,
            is_perfectpalinception_flag, is_uniformpalinception_flag,
            is_paliblock_flag, is_sequencepali_flag,
            is_nakamoto_flag, is_halfinney_flag, is_pizza_flag,
            is_silkroad_flag, is_jpeg_flag, is_hitman_flag, is_trump_flag,
            is_prime_flag, is_vintage_flag, is_nova_flag,
            is_block9450_flag, is_block9_flag, is_block666_flag,
            is_block78_flag, is_block286_flag,
            is_fibonacci_flag, is_rodamorname_flag, is_legacy_flag
        ) VALUES %s
        ON CONFLICT (sat_number) DO UPDATE SET
            trilling = EXCLUDED.trilling,
            zero_count = EXCLUDED.zero_count,
            nine_count = EXCLUDED.nine_count,
            creation_block_node_synchro_flag = EXCLUDED.creation_block_node_synchro_flag
        """
        
        values = []
        for sat in sats_data:
            values.append((
                sat['sat_number'], sat.get('trilling'), sat.get('zero_count'), 
                sat.get('nine_count'), sat['creation_block_id'],
                sat['creation_date'], sat['creation_block_node_synchro_flag'],
                sat.get('is_alpha_flag', False), sat.get('is_uncommon_flag', False),
                sat.get('is_omega_flag', False), sat.get('is_blackuncommon_flag', False),
                sat.get('is_palindrome_flag', False), sat.get('is_epic_flag', False),
                sat.get('is_rare_flag', False), sat.get('is_1d_flag', False),
                sat.get('is_2d_flag', False), sat.get('is_3d_flag', False),
                sat.get('is_tesla_flag', False), sat.get('is_perfectpalinception_flag', False),
                sat.get('is_uniformpalinception_flag', False), sat.get('is_paliblock_flag', False),
                sat.get('is_sequencepali_flag', False), sat.get('is_nakamoto_flag', False),
                sat.get('is_halfinney_flag', False), sat.get('is_pizza_flag', False),
                sat.get('is_silkroad_flag', False), sat.get('is_jpeg_flag', False),
                sat.get('is_hitman_flag', False), sat.get('is_trump_flag', False),
                sat.get('is_prime_flag', False), sat.get('is_vintage_flag', False),
                sat.get('is_nova_flag', False), sat.get('is_block9450_flag', False),
                sat.get('is_block9_flag', False), sat.get('is_block666_flag', False),
                sat.get('is_block78_flag', False), sat.get('is_block286_flag', False),
                sat.get('is_fibonacci_flag', False), sat.get('is_rodamorname_flag', False),
                sat.get('is_legacy_flag', False)
            ))
        
        with self.conn.cursor() as cur:
            psycopg2.extras.execute_values(cur, insert_sql, values)
            self.conn.commit()
    
    def process_block_batch(self, block_batch, all_palindromes):
        """Processes a batch of blocks (for parallelization)"""
        import bisect
        results = []
        
        for block_height, start_sat, end_sat, block_date, node_synced, reward_sats in block_batch:
            block_results = []
            
            # 1. UNCOMMON - Premier satoshi du bloc (TOUJOURS)
            sat_data = self.analyze_satoshi(start_sat, block_height)
            sat_data['is_uncommon_flag'] = True
            sat_data['creation_date'] = block_date
            sat_data['creation_block_node_synchro_flag'] = node_synced
            
            if block_height > 0 and block_height % BLOCKS_PER_HALVING == 0:
                sat_data['is_epic_flag'] = True
            if block_height % BLOCKS_PER_DIFFICULTY_ADJUSTMENT == 0:
                sat_data['is_rare_flag'] = True
            
            # If the block has only one satoshi, it is both uncommon and black uncommon
            if end_sat == start_sat:
                sat_data['is_blackuncommon_flag'] = True
            
            block_results.append(sat_data)
            
            # 2. BLACK UNCOMMON - Last satoshi of the block (if different from first)
            if end_sat != start_sat:
                sat_data = self.analyze_satoshi(end_sat, block_height)
                sat_data['is_blackuncommon_flag'] = True
                sat_data['creation_date'] = block_date
                sat_data['creation_block_node_synchro_flag'] = node_synced
                block_results.append(sat_data)
            
            # 3. ALPHA SATS - Multiples de 100,000,000
            first_alpha = ((start_sat + 99_999_999) // 100_000_000) * 100_000_000
            current_alpha = first_alpha
            
            while current_alpha <= end_sat and current_alpha <= MAX_SUPPLY:
                # Avoid duplicates only if different from start and end
                if current_alpha != start_sat and current_alpha != end_sat:
                    sat_data = self.analyze_satoshi(current_alpha, block_height)
                    sat_data['is_alpha_flag'] = True
                    sat_data['creation_date'] = block_date
                    sat_data['creation_block_node_synchro_flag'] = node_synced
                    block_results.append(sat_data)
                # If it's the same as start or end, just add the flag
                elif current_alpha == start_sat:
                    # Find and update existing sat
                    for data in block_results:
                        if data['sat_number'] == current_alpha:
                            data['is_alpha_flag'] = True
                            break
                elif current_alpha == end_sat:
                    for data in block_results:
                        if data['sat_number'] == current_alpha:
                            data['is_alpha_flag'] = True
                            break
                current_alpha += 100_000_000
            
            # 4. OMEGA SATS - Fins de bitcoin (99,999,999, etc.)
            first_omega = ((start_sat // 100_000_000) + 1) * 100_000_000 - 1
            if first_omega < start_sat:
                first_omega += 100_000_000
            
            current_omega = first_omega
            while current_omega <= end_sat and current_omega <= MAX_SUPPLY:
                # Avoid duplicates only if different from start and end
                if current_omega != start_sat and current_omega != end_sat:
                    sat_data = self.analyze_satoshi(current_omega, block_height)
                    sat_data['is_omega_flag'] = True
                    sat_data['creation_date'] = block_date
                    sat_data['creation_block_node_synchro_flag'] = node_synced
                    block_results.append(sat_data)
                # If it's the same as start or end, just add the flag
                elif current_omega == start_sat:
                    for data in block_results:
                        if data['sat_number'] == current_omega:
                            data['is_omega_flag'] = True
                            break
                elif current_omega == end_sat:
                    for data in block_results:
                        if data['sat_number'] == current_omega:
                            data['is_omega_flag'] = True
                            break
                current_omega += 100_000_000
            
            # 5. PALINDROMES - Binary search in pre-calculated list
            left_idx = bisect.bisect_left(all_palindromes, start_sat)
            right_idx = bisect.bisect_right(all_palindromes, end_sat)
            
            for pal in all_palindromes[left_idx:right_idx]:
                # Check if this palindrome is already in results
                already_exists = False
                for data in block_results:
                    if data['sat_number'] == pal:
                        data['is_palindrome_flag'] = True
                        already_exists = True
                        break
                
                if not already_exists:
                    sat_data = self.analyze_satoshi(pal, block_height)
                    sat_data['is_palindrome_flag'] = True
                    sat_data['creation_date'] = block_date
                    sat_data['creation_block_node_synchro_flag'] = node_synced
                    block_results.append(sat_data)
            
            results.extend(block_results)
        
        return results
    
    def run(self, max_blocks: int = None):
        """Launches the indexing process with parallelization"""
        try:
            logging.info("Starting Rare Satoshis indexing")
            
            # Table creation
            self.create_table()
            
            # Check if there's already data
            last_processed_block = -1
            try:
                with self.conn.cursor() as cur:
                    cur.execute("SELECT MAX(creation_block_id) FROM rare_sats_master")
                    result = cur.fetchone()
                    if result and result[0] is not None:
                        last_processed_block = result[0]
                        logging.info(f"Resuming from block {last_processed_block + 1}")
            except:
                logging.info("Starting from the beginning")
            
            # Block ranges calculation
            logging.info("Calculating block ranges...")
            block_ranges = self.calculate_block_ranges()
            
            if max_blocks:
                block_ranges = block_ranges[:max_blocks]
            
            # Filter already processed blocks
            if last_processed_block >= 0:
                block_ranges = [br for br in block_ranges if br[0] > last_processed_block]
                logging.info(f"Remaining blocks to process: {len(block_ranges)}")
            
            # PALINDROMES PRE-CALCULATION
            logging.info("Pre-calculating all palindromes...")
            all_palindromes = []
            for length in tqdm(range(1, 18), desc="Generating palindromes"):  # Up to 17 digits inclusive
                if length <= 10:
                    all_palindromes.extend(self.generate_palindromes_of_length(length))
                else:
                    pals = self.generate_palindromes_of_length(length)
                    all_palindromes.extend([p for p in pals if p <= MAX_SUPPLY])
            
            all_palindromes = sorted(all_palindromes)
            logging.info(f"Total pre-calculated palindromes: {len(all_palindromes):,}")
            
            # PARALLEL PROCESSING
            logging.info(f"Parallel processing of {len(block_ranges)} blocks with {MAX_WORKERS} threads...")
            
            total_sats = 0
            CHUNK_SIZE = 1000  # Number of blocks to process per batch
            
            with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
                with tqdm(total=len(block_ranges), desc="Processing blocks") as pbar:
                    
                    for i in range(0, len(block_ranges), CHUNK_SIZE):
                        chunk = block_ranges[i:i+CHUNK_SIZE]
                        
                        # Divide the chunk between workers
                        chunk_per_worker = len(chunk) // MAX_WORKERS + 1
                        futures = []
                        
                        for j in range(0, len(chunk), chunk_per_worker):
                            worker_chunk = chunk[j:j+chunk_per_worker]
                            if worker_chunk:
                                future = executor.submit(self.process_block_batch, worker_chunk, all_palindromes)
                                futures.append(future)
                        
                        # Wait and collect results
                        batch_to_insert = []
                        for future in concurrent.futures.as_completed(futures):
                            results = future.result()
                            batch_to_insert.extend(results)
                            total_sats += len(results)
                        
                        # Insert complete batch
                        if batch_to_insert:
                            self.insert_batch(batch_to_insert)
                        
                        pbar.update(len(chunk))
                        
                        # Progress log
                        if (i // CHUNK_SIZE) % 10 == 0:
                            current_block = chunk[-1][0] if chunk else 0
                            logging.info(f"Block {current_block}: {total_sats:,} rare sats found")
            
            # Create indexes
            self.create_indexes()
            
            logging.info(f"Indexing completed: {total_sats:,} rare satoshis indexed")
            
        except Exception as e:
            logging.error(f"Error during indexing: {e}")
            self.conn.rollback()
            raise
        finally:
            if self.conn:
                self.conn.close()
        """Launches the indexing process with palindromes pre-calculation"""
        try:
            logging.info("Starting Rare Satoshis indexing")
            
            # Table creation
            self.create_table()
            
            # Check if there's already data
            last_processed_block = -1
            try:
                with self.conn.cursor() as cur:
                    cur.execute("SELECT MAX(creation_block_id) FROM rare_sats_master")
                    result = cur.fetchone()
                    if result and result[0] is not None:
                        last_processed_block = result[0]
                        logging.info(f"Resuming from block {last_processed_block + 1}")
            except:
                logging.info("Starting from the beginning")
            
            # Block ranges calculation
            logging.info("Calculating block ranges...")
            block_ranges = self.calculate_block_ranges()
            
            if max_blocks:
                block_ranges = block_ranges[:max_blocks]
            
            # Filter already processed blocks
            if last_processed_block >= 0:
                block_ranges = [br for br in block_ranges if br[0] > last_processed_block]
                logging.info(f"Remaining blocks to process: {len(block_ranges)}")
            
            # PALINDROMES PRE-CALCULATION (only once)
            logging.info("Pre-calculating all palindromes...")
            all_palindromes = []
            for length in tqdm(range(1, 17), desc="Generating palindromes"):  # Limit to 16 digits
                if length <= 10:  # Generate all palindromes up to 10 digits
                    all_palindromes.extend(self.generate_palindromes_of_length(length))
                elif length <= 15:  # For 11-15 digits, limit
                    pals = self.generate_palindromes_of_length(length)
                    all_palindromes.extend([p for p in pals if p <= MAX_SUPPLY])
            
            all_palindromes = sorted(all_palindromes)
            logging.info(f"Total pre-calculated palindromes: {len(all_palindromes):,}")
            
            # Create index for binary search
            import bisect
            
            logging.info(f"Processing {len(block_ranges)} blocks...")
            
            # Batch processing
            batch = []
            total_sats = 0
            
            with tqdm(total=len(block_ranges), desc="Processing blocks") as pbar:
                for block_height, start_sat, end_sat, block_date, node_synced, reward_sats in block_ranges:
                    
                    # 1. UNCOMMON - Premier satoshi du bloc
                    sat_data = self.analyze_satoshi(start_sat, block_height)
                    sat_data['is_uncommon_flag'] = True
                    sat_data['creation_date'] = block_date
                    sat_data['creation_block_node_synchro_flag'] = node_synced
                    
                    # Epic: first sat of first block after halving
                    if block_height > 0 and block_height % BLOCKS_PER_HALVING == 0:
                        sat_data['is_epic_flag'] = True
                    
                    # Rare: first sat of first block after difficulty adjustment
                    if block_height % BLOCKS_PER_DIFFICULTY_ADJUSTMENT == 0:
                        sat_data['is_rare_flag'] = True
                    
                    batch.append(sat_data)
                    total_sats += 1
                    
                    # 2. BLACK UNCOMMON - Dernier satoshi du bloc
                    if end_sat != start_sat:
                        sat_data = self.analyze_satoshi(end_sat, block_height)
                        sat_data['is_blackuncommon_flag'] = True
                        sat_data['creation_date'] = block_date
                        sat_data['creation_block_node_synchro_flag'] = node_synced
                        batch.append(sat_data)
                        total_sats += 1
                    
                    # 3. ALPHA SATS - Multiples de 100,000,000
                    first_alpha = ((start_sat + 99_999_999) // 100_000_000) * 100_000_000
                    current_alpha = first_alpha
                    
                    while current_alpha <= end_sat:
                        if current_alpha >= start_sat and current_alpha != start_sat and current_alpha != end_sat:
                            sat_data = self.analyze_satoshi(current_alpha, block_height)
                            sat_data['is_alpha_flag'] = True
                            sat_data['creation_date'] = block_date
                            sat_data['creation_block_node_synchro_flag'] = node_synced
                            batch.append(sat_data)
                            total_sats += 1
                        current_alpha += 100_000_000
                    
                    # 4. OMEGA SATS - Fins de bitcoin
                    first_omega = ((start_sat // 100_000_000) + 1) * 100_000_000 - 1
                    if first_omega < start_sat:
                        first_omega += 100_000_000
                    
                    current_omega = first_omega
                    while current_omega <= end_sat:
                        if current_omega >= start_sat and current_omega != start_sat and current_omega != end_sat:
                            sat_data = self.analyze_satoshi(current_omega, block_height)
                            sat_data['is_omega_flag'] = True
                            sat_data['creation_date'] = block_date
                            sat_data['creation_block_node_synchro_flag'] = node_synced
                            batch.append(sat_data)
                            total_sats += 1
                        current_omega += 100_000_000
                    
                    # 5. PALINDROMES - Binary search in pre-calculated list
                    left_idx = bisect.bisect_left(all_palindromes, start_sat)
                    right_idx = bisect.bisect_right(all_palindromes, end_sat)
                    
                    for pal in all_palindromes[left_idx:right_idx]:
                        if pal != start_sat and pal != end_sat:  # Avoid duplicates
                            sat_data = self.analyze_satoshi(pal, block_height)
                            sat_data['is_palindrome_flag'] = True
                            sat_data['creation_date'] = block_date
                            sat_data['creation_block_node_synchro_flag'] = node_synced
                            batch.append(sat_data)
                            total_sats += 1
                    
                    # Batch insertion
                    if len(batch) >= BATCH_SIZE:
                        self.insert_batch(batch)
                        batch = []
                    
                    pbar.update(1)
                    
                    if block_height % 10000 == 0:
                        logging.info(f"Block {block_height}: {total_sats:,} rare sats found")
                        if batch:
                            self.insert_batch(batch)
                            batch = []
            
            # Insert last batch
            if batch:
                self.insert_batch(batch)
            
            # Create indexes
            self.create_indexes()
            
            logging.info(f"Indexing completed: {total_sats:,} rare satoshis indexed")
            
        except Exception as e:
            logging.error(f"Error during indexing: {e}")
            self.conn.rollback()
            raise
        finally:
            if self.conn:
                self.conn.close()
    
    def find_palindromes_in_range(self, start: int, end: int) -> List[int]:
        """Finds all palindromes in a given range"""
        palindromes = []
        
        # Determine minimum and maximum length
        min_length = len(str(start))
        max_length = len(str(end))
        
        for length in range(min_length, min(max_length + 1, 18)):
            for pal in self.generate_palindromes_of_length(length):
                if start <= pal <= end:
                    palindromes.append(pal)
                elif pal > end:
                    break
        
        return palindromes
    
    def generate_palindromes_of_length(self, length: int) -> List[int]:
        """Generates all palindromes of a given length"""
        palindromes = []
        
        if length == 1:
            return list(range(10))
        elif length % 2 == 0:  # Even length
            half_len = length // 2
            for i in range(10**(half_len-1), 10**half_len):
                s = str(i)
                pal = int(s + s[::-1])
                palindromes.append(pal)
        else:  # Odd length
            half_len = (length - 1) // 2
            start_range = 10**(half_len-1) if half_len > 0 else 0
            end_range = 10**half_len if half_len > 0 else 1
            for i in range(start_range, end_range):
                s = str(i) if i > 0 else ""
                for middle in range(10):
                    pal = int(s + str(middle) + s[::-1]) if s else middle
                    palindromes.append(pal)
        
        return sorted(palindromes)
        """Launches the optimized indexing process"""
        try:
            logging.info("Starting Rare Satoshis indexing")
            
            # Table creation
            self.create_table()
            
            # Check if there's already data
            last_processed_block = -1
            try:
                with self.conn.cursor() as cur:
                    cur.execute("SELECT MAX(creation_block_id) FROM rare_sats_master")
                    result = cur.fetchone()
                    if result and result[0] is not None:
                        last_processed_block = result[0]
                        logging.info(f"Resuming from block {last_processed_block + 1}")
            except:
                logging.info("Starting from the beginning")
            
            # Block ranges calculation
            logging.info("Calculating block ranges...")
            block_ranges = self.calculate_block_ranges()
            
            if max_blocks:
                block_ranges = block_ranges[:max_blocks]
            
            # Filter already processed blocks
            if last_processed_block >= 0:
                block_ranges = [br for br in block_ranges if br[0] > last_processed_block]
                logging.info(f"Remaining blocks to process: {len(block_ranges)}")
            
            # PRE-CALCULATION OF ALL RARE SATS (only once)
            logging.info("Pre-calculating all rare sats...")
            
            # 1. Generate all palindromes
            logging.info("Generating all palindromes...")
            all_palindromes = set()
            for length in tqdm(range(1, 18), desc="Longueurs de palindromes"):
                all_palindromes.update(self.generate_all_palindromes_of_length(length))
            all_palindromes = sorted(list(all_palindromes))
            logging.info(f"Total palindromes: {len(all_palindromes):,}")
            
            # 2. Generate all Alpha sats
            logging.info("Generating Alpha sats...")
            all_alphas = []
            alpha = 0
            while alpha <= MAX_SUPPLY:
                all_alphas.append(alpha)
                alpha += 100_000_000
            logging.info(f"Total Alpha sats: {len(all_alphas):,}")
            
            # 3. Generate all Omega sats
            logging.info("Generating Omega sats...")
            all_omegas = []
            omega = 99_999_999
            while omega <= MAX_SUPPLY:
                all_omegas.append(omega)
                omega += 100_000_000
            logging.info(f"Total Omega sats: {len(all_omegas):,}")
            
            # Create index for fast search
            logging.info("Creating rare sats index...")
            rare_sats_by_number = {}
            
            # Indexer les palindromes
            for pal in all_palindromes:
                rare_sats_by_number[pal] = {'is_palindrome': True}
            
            # Indexer les Alphas
            for alpha in all_alphas:
                if alpha not in rare_sats_by_number:
                    rare_sats_by_number[alpha] = {}
                rare_sats_by_number[alpha]['is_alpha'] = True
            
            # Indexer les Omegas
            for omega in all_omegas:
                if omega not in rare_sats_by_number:
                    rare_sats_by_number[omega] = {}
                rare_sats_by_number[omega]['is_omega'] = True
            
            # BLOCK PROCESSING
            logging.info(f"Processing {len(block_ranges)} blocks...")
            batch = []
            total_sats = 0
            
            # Create a sorted list of all rare sats for fast search
            all_rare_sats = sorted(rare_sats_by_number.keys())
            
            with tqdm(total=len(block_ranges), desc="Processing blocks") as pbar:
                for block_height, start_sat, end_sat, block_date, node_synced, reward_sats in block_ranges:
                    
                    # 1. Uncommon (first sat of block) - always rare
                    sat_data = self.analyze_satoshi(start_sat, block_height)
                    sat_data['creation_date'] = block_date
                    sat_data['creation_block_node_synchro_flag'] = node_synced
                    sat_data['is_uncommon_flag'] = True
                    if start_sat in rare_sats_by_number:
                        # Apply other flags if present
                        flags = rare_sats_by_number[start_sat]
                        if 'is_palindrome' in flags:
                            sat_data['is_palindrome_flag'] = True
                        if 'is_alpha' in flags:
                            sat_data['is_alpha_flag'] = True
                    batch.append(sat_data)
                    total_sats += 1
                    
                    # 2. Black Uncommon (last sat of block) - always rare
                    if end_sat != start_sat:  # Avoid duplicates for 1-sat blocks
                        sat_data = self.analyze_satoshi(end_sat, block_height)
                        sat_data['creation_date'] = block_date
                        sat_data['creation_block_node_synchro_flag'] = node_synced
                        sat_data['is_blackuncommon_flag'] = True
                        if end_sat in rare_sats_by_number:
                            flags = rare_sats_by_number[end_sat]
                            if 'is_palindrome' in flags:
                                sat_data['is_palindrome_flag'] = True
                            if 'is_omega' in flags:
                                sat_data['is_omega_flag'] = True
                        batch.append(sat_data)
                        total_sats += 1
                    
                    # 3. Binary search to find rare sats in this range
                    # Use bisect to efficiently find sats in the range
                    import bisect
                    left_idx = bisect.bisect_left(all_rare_sats, start_sat)
                    right_idx = bisect.bisect_right(all_rare_sats, end_sat)
                    
                    for sat_num in all_rare_sats[left_idx:right_idx]:
                        if sat_num != start_sat and sat_num != end_sat:  # Avoid duplicates
                            sat_data = self.analyze_satoshi(sat_num, block_height)
                            sat_data['creation_date'] = block_date
                            sat_data['creation_block_node_synchro_flag'] = node_synced
                            
                            # Apply pre-calculated flags
                            flags = rare_sats_by_number[sat_num]
                            if 'is_palindrome' in flags:
                                sat_data['is_palindrome_flag'] = True
                            if 'is_alpha' in flags:
                                sat_data['is_alpha_flag'] = True
                            if 'is_omega' in flags:
                                sat_data['is_omega_flag'] = True
                            
                            batch.append(sat_data)
                            total_sats += 1
                    
                    # Batch insertion
                    if len(batch) >= BATCH_SIZE:
                        self.insert_batch_dict(batch)
                        batch = []
                    
                    pbar.update(1)
                    
                    if block_height % 10000 == 0:
                        logging.info(f"Block {block_height}: {total_sats:,} rare sats found")
            
            # Insert last batch
            if batch:
                self.insert_batch_dict(batch)
            
            # Create indexes
            if last_processed_block == -1 or len(block_ranges) > 0:
                self.create_indexes()
            
            logging.info(f"Indexing completed: {total_sats:,} rare satoshis indexed")
            
        except Exception as e:
            logging.error(f"Error during indexing: {e}")
            self.conn.rollback()
            raise
        finally:
            if self.conn:
                self.conn.close()
    
    def generate_all_palindromes_of_length(self, length: int) -> List[int]:
        """Generates all palindromes of a given length up to MAX_SUPPLY"""
        palindromes = []
        
        if length == 1:
            return list(range(10))
        elif length % 2 == 0:  # Even length
            half_len = length // 2
            for i in range(10**(half_len-1), 10**half_len):
                s = str(i)
                pal = int(s + s[::-1])
                if pal <= MAX_SUPPLY:
                    palindromes.append(pal)
        else:  # Odd length
            half_len = (length - 1) // 2
            start_range = 10**(half_len-1) if half_len > 0 else 0
            for i in range(start_range, 10**half_len):
                s = str(i) if i > 0 else ""
                for middle in range(10):
                    pal = int(s + str(middle) + s[::-1]) if s else middle
                    if pal <= MAX_SUPPLY:
                        palindromes.append(pal)
        
        return palindromes
    
    def insert_batch_dict(self, sats_data: List[Dict]):
        """Modified version to handle dictionaries"""
        if not sats_data:
            return
        
        values = []
        for sat in sats_data:
            values.append((
                sat['sat_number'], sat.get('trilling'), sat.get('zero_count'), 
                sat.get('nine_count'), sat['creation_block_id'],
                sat['creation_date'], sat['creation_block_node_synchro_flag'],
                sat.get('is_alpha_flag', False), sat.get('is_uncommon_flag', False),
                sat.get('is_omega_flag', False), sat.get('is_blackuncommon_flag', False),
                sat.get('is_palindrome_flag', False), sat.get('is_epic_flag', False),
                sat.get('is_rare_flag', False), sat.get('is_1d_flag', False),
                sat.get('is_2d_flag', False), sat.get('is_3d_flag', False),
                sat.get('is_tesla_flag', False), sat.get('is_perfectpalinception_flag', False),
                sat.get('is_uniformpalinception_flag', False), sat.get('is_paliblock_flag', False),
                sat.get('is_sequencepali_flag', False), sat.get('is_nakamoto_flag', False),
                sat.get('is_halfinney_flag', False), sat.get('is_pizza_flag', False),
                sat.get('is_silkroad_flag', False), sat.get('is_jpeg_flag', False),
                sat.get('is_hitman_flag', False), sat.get('is_trump_flag', False),
                sat.get('is_prime_flag', False), sat.get('is_vintage_flag', False),
                sat.get('is_nova_flag', False), sat.get('is_block9450_flag', False),
                sat.get('is_block9_flag', False), sat.get('is_block666_flag', False),
                sat.get('is_block78_flag', False), sat.get('is_block286_flag', False),
                sat.get('is_fibonacci_flag', False), sat.get('is_rodamorname_flag', False),
                sat.get('is_legacy_flag', False)
            ))
        
        insert_sql = """
        INSERT INTO rare_sats_master (
            sat_number, trilling, zero_count, nine_count, creation_block_id,
            creation_date, creation_block_node_synchro_flag,
            is_alpha_flag, is_uncommon_flag, is_omega_flag, is_blackuncommon_flag,
            is_palindrome_flag, is_epic_flag, is_rare_flag,
            is_1d_flag, is_2d_flag, is_3d_flag, is_tesla_flag,
            is_perfectpalinception_flag, is_uniformpalinception_flag,
            is_paliblock_flag, is_sequencepali_flag,
            is_nakamoto_flag, is_halfinney_flag, is_pizza_flag,
            is_silkroad_flag, is_jpeg_flag, is_hitman_flag, is_trump_flag,
            is_prime_flag, is_vintage_flag, is_nova_flag,
            is_block9450_flag, is_block9_flag, is_block666_flag,
            is_block78_flag, is_block286_flag,
            is_fibonacci_flag, is_rodamorname_flag, is_legacy_flag
        ) VALUES %s
        ON CONFLICT (sat_number) DO UPDATE SET
            trilling = EXCLUDED.trilling,
            zero_count = EXCLUDED.zero_count,
            nine_count = EXCLUDED.nine_count,
            creation_block_node_synchro_flag = EXCLUDED.creation_block_node_synchro_flag
        """
        
        with self.conn.cursor() as cur:
            psycopg2.extras.execute_values(cur, insert_sql, values)
            self.conn.commit()
        """Launches the indexing process"""
        try:
            logging.info("Starting Rare Satoshis indexing")
            
            # Table creation
            self.create_table()
            
            # Check if there's already data
            last_processed_block = -1
            try:
                with self.conn.cursor() as cur:
                    cur.execute("SELECT MAX(creation_block_id) FROM rare_sats_master")
                    result = cur.fetchone()
                    if result and result[0] is not None:
                        last_processed_block = result[0]
                        logging.info(f"Resuming from block {last_processed_block + 1}")
            except:
                logging.info("Starting from the beginning")
            
            # Block ranges calculation
            block_ranges = self.calculate_block_ranges()
            
            if max_blocks:
                block_ranges = block_ranges[:max_blocks]
            
            # Filter already processed blocks
            if last_processed_block >= 0:
                block_ranges = [br for br in block_ranges if br[0] > last_processed_block]
                logging.info(f"Remaining blocks to process: {len(block_ranges)}")
            
            logging.info(f"Processing {len(block_ranges)} blocks")
            
            # Batch processing
            batch = []
            total_sats = 0
            
            with tqdm(total=len(block_ranges), desc="Processing blocks") as pbar:
                for block_data in block_ranges:
                    rare_sats = self.process_block_range(block_data)
                    batch.extend(rare_sats)
                    total_sats += len(rare_sats)
                    
                    if len(batch) >= BATCH_SIZE:
                        self.insert_batch(batch)
                        batch = []
                    
                    pbar.update(1)
                    
                    if block_data[0] % 10000 == 0:
                        logging.info(f"Block {block_data[0]}: {total_sats:,} rare sats found")
            
            # Insert last batch
            if batch:
                self.insert_batch(batch)
            
            # Create indexes only if processing everything
            if last_processed_block == -1 or len(block_ranges) > 0:
                self.create_indexes()
            
            logging.info(f"Indexing completed: {total_sats:,} rare satoshis indexed")
            
        except Exception as e:
            logging.error(f"Error during indexing: {e}")
            self.conn.rollback()
            raise
        finally:
            if self.conn:
                self.conn.close()
    
    def create_indexes(self):
        """Creates indexes to optimize queries"""
        logging.info("Creating indexes...")
        
        # List of all flags to automatically create indexes
        flag_columns = [
            'is_alpha_flag', 'is_uncommon_flag', 'is_omega_flag', 'is_blackuncommon_flag',
            'is_palindrome_flag', 'is_epic_flag', 'is_rare_flag',
            'is_1d_flag', 'is_2d_flag', 'is_3d_flag', 'is_tesla_flag',
            'is_perfectpalinception_flag', 'is_uniformpalinception_flag',
            'is_paliblock_flag', 'is_sequencepali_flag',
            'is_nakamoto_flag', 'is_halfinney_flag', 'is_pizza_flag',
            'is_silkroad_flag', 'is_jpeg_flag', 'is_hitman_flag', 'is_trump_flag',
            'is_prime_flag', 'is_vintage_flag', 'is_nova_flag',
            'is_block9450_flag', 'is_block9_flag', 'is_block666_flag',
            'is_block78_flag', 'is_block286_flag',
            'is_fibonacci_flag', 'is_rodamorname_flag', 'is_legacy_flag'
        ]
        
        indexes = []
        
        # BRIN index for sequential columns (block and date)
        # BRIN is ideal for large tables with ordered data
        indexes.extend([
            "CREATE INDEX IF NOT EXISTS idx_rare_sats_block_brin ON rare_sats_master USING BRIN(creation_block_id)",
            "CREATE INDEX IF NOT EXISTS idx_rare_sats_date_brin ON rare_sats_master USING BRIN(creation_date)",
            "CREATE INDEX IF NOT EXISTS idx_rare_sats_sat_number_brin ON rare_sats_master USING BRIN(sat_number)",
            "CREATE INDEX IF NOT EXISTS idx_rare_sats_block_date_brin ON rare_sats_master USING BRIN(creation_block_id, creation_date)"
        ])
        
        # B-tree index for counters (range queries)
        indexes.extend([
            "CREATE INDEX IF NOT EXISTS idx_rare_sats_trilling ON rare_sats_master(trilling) WHERE trilling > 0",
            "CREATE INDEX IF NOT EXISTS idx_rare_sats_zero_count ON rare_sats_master(zero_count) WHERE zero_count > 0",
            "CREATE INDEX IF NOT EXISTS idx_rare_sats_nine_count ON rare_sats_master(nine_count) WHERE nine_count > 0"
        ])
        
        # Create partial B-tree index for each flag
        for flag in flag_columns:
            index_name = f"idx_rare_sats_{flag.replace('is_', '').replace('_flag', '')}"
            indexes.append(f"CREATE INDEX IF NOT EXISTS {index_name} ON rare_sats_master({flag}) WHERE {flag} = true")
        
        # Composite indexes for frequent queries combining multiple criteria
        indexes.extend([
            "CREATE INDEX IF NOT EXISTS idx_rare_sats_palindrome_2d ON rare_sats_master(is_palindrome_flag, is_2d_flag) WHERE is_palindrome_flag = true AND is_2d_flag = true",
            "CREATE INDEX IF NOT EXISTS idx_rare_sats_palindrome_3d ON rare_sats_master(is_palindrome_flag, is_3d_flag) WHERE is_palindrome_flag = true AND is_3d_flag = true",
            "CREATE INDEX IF NOT EXISTS idx_rare_sats_uncommon_vintage ON rare_sats_master(is_uncommon_flag, is_vintage_flag) WHERE is_uncommon_flag = true AND is_vintage_flag = true",
            "CREATE INDEX IF NOT EXISTS idx_rare_sats_alpha_vintage ON rare_sats_master(is_alpha_flag, is_vintage_flag) WHERE is_alpha_flag = true AND is_vintage_flag = true",
            "CREATE INDEX IF NOT EXISTS idx_rare_sats_node_sync ON rare_sats_master(creation_block_node_synchro_flag) WHERE creation_block_node_synchro_flag = true"
        ])
        
        # Index for tracking columns (if they are used)
        indexes.extend([
            "CREATE INDEX IF NOT EXISTS idx_rare_sats_last_block ON rare_sats_master(last_block_height) WHERE last_block_height IS NOT NULL",
            "CREATE INDEX IF NOT EXISTS idx_rare_sats_inscription ON rare_sats_master(ever_had_inscription) WHERE ever_had_inscription = true"
        ])
        
        # Execute indexes in batches with error handling
        with self.conn.cursor() as cur:
            created_count = 0
            failed_count = 0
            
            for idx_sql in tqdm(indexes, desc="Creating indexes"):
                try:
                    cur.execute(idx_sql)
                    self.conn.commit()
                    created_count += 1
                except Exception as e:
                    logging.warning(f"Index already exists or error: {e}")
                    failed_count += 1
                    self.conn.rollback()
        
        logging.info(f"Indexes created: {created_count}, Failures/Existing: {failed_count}")
        
        # Update table statistics to optimize queries
        logging.info("Updating table statistics...")
        with self.conn.cursor() as cur:
            cur.execute("ANALYZE rare_sats_master;")
            self.conn.commit()
        logging.info("Statistics updated")

def main():
    """Main function"""
    parser = argparse.ArgumentParser(description='Rare Satoshis Indexing')
    parser.add_argument('--max-blocks', type=int, help='Maximum number of blocks to process')
    parser.add_argument('--reset', action='store_true', help='Reset table before indexing')
    
    args = parser.parse_args()
    
    indexer = RareSatsIndexer()
    
    if args.reset:
        response = input("Do you really want to reset the table? (yes/no): ")
        if response.lower() == 'yes':
            with indexer.conn.cursor() as cur:
                cur.execute("DROP TABLE IF EXISTS rare_sats_master CASCADE")
                indexer.conn.commit()
            logging.info("Table deleted")
    
    try:
        indexer.run(max_blocks=args.max_blocks)
    except Exception as e:
        logging.error(f"Error during execution: {e}")
    finally:
        # Ensure connection is properly closed
        if hasattr(indexer, 'conn') and indexer.conn and not indexer.conn.closed:
            indexer.conn.close()
            logging.info("Connection closed properly")

if __name__ == "__main__":
    import argparse
    main()