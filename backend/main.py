from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import List, Dict, Any
from fastapi.middleware.cors import CORSMiddleware
from fastapi import WebSocket, WebSocketDisconnect
from typing import Set
import os
from dotenv import load_dotenv

# Load environment variables from .env file FIRST
load_dotenv()

app = FastAPI(
    title="VectorShift Pipeline API",
    description="API for pipeline parsing and DAG validation",
    version="1.0.0"
)

# CORS configuration - must be added before routes
# Allow common localhost ports for development
origins = [
    "http://localhost:3000",
    "http://localhost:3001",
    "http://localhost:3002",
    "http://localhost:3003",
    "http://127.0.0.1:3000",
    "http://127.0.0.1:3001",
    "http://127.0.0.1:3002",
    "http://127.0.0.1:3003",
]

app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"],
    allow_headers=["*"],
    expose_headers=["*"],
    max_age=3600,  # Cache preflight requests for 1 hour
)

# Simple in-memory WebSocket rooms for collaboration
rooms: Dict[str, Set[WebSocket]] = {}

# Simple in-memory storage for shared canvases and templates
from uuid import uuid4
shared_store: Dict[str, Dict[str, Any]] = {}
template_store: Dict[str, Dict[str, Any]] = {}

# ============================================
# COMPREHENSIVE TEMPLATES FOR TESTING
# 10 Easy + 10 Medium + 10 Complex = 30 Templates
# ============================================

# ========== EASY TEMPLATES (10) ==========
# Basic single node operations and simple 2-3 node pipelines

template_store['easy_01_input_output'] = {
    'id': 'easy_01_input_output',
    'name': 'Easy 01: Input to Output',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 100, 'y': 100}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': 'Hello World', 'inputType': 'Text', 'inputName': 'input_1'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 400, 'y': 100}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'output-1'},
    ]
}

template_store['easy_02_math_add'] = {
    'id': 'easy_02_math_add',
    'name': 'Easy 02: Math Addition',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 50, 'y': 100}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': '5', 'inputType': 'Number', 'inputName': 'input_1'}},
        {'id': 'input-2', 'type': 'customInput', 'position': {'x': 50, 'y': 200}, 'data': {'id': 'input-2', 'type': 'customInput', 'value': '3', 'inputType': 'Number', 'inputName': 'input_2'}},
        {'id': 'math-1', 'type': 'math', 'position': {'x': 300, 'y': 150}, 'data': {'id': 'math-1', 'type': 'math', 'operation': 'add'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 550, 'y': 150}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'math-1', 'targetHandle': 'a'},
        {'id': 'e2', 'source': 'input-2', 'target': 'math-1', 'targetHandle': 'b'},
        {'id': 'e3', 'source': 'math-1', 'target': 'output-1'},
    ]
}

template_store['easy_03_math_subtract'] = {
    'id': 'easy_03_math_subtract',
    'name': 'Easy 03: Math Subtraction',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 50, 'y': 100}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': '10', 'inputType': 'Number', 'inputName': 'input_1'}},
        {'id': 'input-2', 'type': 'customInput', 'position': {'x': 50, 'y': 200}, 'data': {'id': 'input-2', 'type': 'customInput', 'value': '4', 'inputType': 'Number', 'inputName': 'input_2'}},
        {'id': 'math-1', 'type': 'math', 'position': {'x': 300, 'y': 150}, 'data': {'id': 'math-1', 'type': 'math', 'operation': 'subtract'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 550, 'y': 150}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'math-1', 'targetHandle': 'a'},
        {'id': 'e2', 'source': 'input-2', 'target': 'math-1', 'targetHandle': 'b'},
        {'id': 'e3', 'source': 'math-1', 'target': 'output-1'},
    ]
}

template_store['easy_04_math_multiply'] = {
    'id': 'easy_04_math_multiply',
    'name': 'Easy 04: Math Multiplication',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 50, 'y': 100}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': '6', 'inputType': 'Number', 'inputName': 'input_1'}},
        {'id': 'input-2', 'type': 'customInput', 'position': {'x': 50, 'y': 200}, 'data': {'id': 'input-2', 'type': 'customInput', 'value': '7', 'inputType': 'Number', 'inputName': 'input_2'}},
        {'id': 'math-1', 'type': 'math', 'position': {'x': 300, 'y': 150}, 'data': {'id': 'math-1', 'type': 'math', 'operation': 'multiply'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 550, 'y': 150}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'math-1', 'targetHandle': 'a'},
        {'id': 'e2', 'source': 'input-2', 'target': 'math-1', 'targetHandle': 'b'},
        {'id': 'e3', 'source': 'math-1', 'target': 'output-1'},
    ]
}

template_store['easy_05_text_template'] = {
    'id': 'easy_05_text_template',
    'name': 'Easy 05: Text Template',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 100, 'y': 100}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': 'John', 'inputType': 'Text', 'inputName': 'input_1'}},
        {'id': 'text-1', 'type': 'text', 'position': {'x': 350, 'y': 100}, 'data': {'id': 'text-1', 'type': 'text', 'text': 'Hello {{input}}!'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 600, 'y': 100}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'text-1'},
        {'id': 'e2', 'source': 'text-1', 'target': 'output-1'},
    ]
}

template_store['easy_06_text_multi_var'] = {
    'id': 'easy_06_text_multi_var',
    'name': 'Easy 06: Text Multi Variable',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 50, 'y': 100}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': 'Alice', 'inputType': 'Text', 'inputName': 'input_1'}},
        {'id': 'input-2', 'type': 'customInput', 'position': {'x': 50, 'y': 200}, 'data': {'id': 'input-2', 'type': 'customInput', 'value': '25', 'inputType': 'Number', 'inputName': 'input_2'}},
        {'id': 'text-1', 'type': 'text', 'position': {'x': 350, 'y': 150}, 'data': {'id': 'text-1', 'type': 'text', 'text': '{{input}} is {{input}} years old'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 600, 'y': 150}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'text-1'},
        {'id': 'e2', 'source': 'input-2', 'target': 'text-1'},
        {'id': 'e3', 'source': 'text-1', 'target': 'output-1'},
    ]
}

template_store['easy_07_transform_double'] = {
    'id': 'easy_07_transform_double',
    'name': 'Easy 07: Transform Double',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 100, 'y': 100}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': '5', 'inputType': 'Number', 'inputName': 'input_1'}},
        {'id': 'transform-1', 'type': 'transform', 'position': {'x': 350, 'y': 100}, 'data': {'id': 'transform-1', 'type': 'transform', 'expression': 'value * 2'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 600, 'y': 100}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'transform-1'},
        {'id': 'e2', 'source': 'transform-1', 'target': 'output-1'},
    ]
}

template_store['easy_08_filter_greater'] = {
    'id': 'easy_08_filter_greater',
    'name': 'Easy 08: Filter Greater Than',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 100, 'y': 100}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': '15', 'inputType': 'Number', 'inputName': 'input_1'}},
        {'id': 'filter-1', 'type': 'filter', 'position': {'x': 350, 'y': 100}, 'data': {'id': 'filter-1', 'type': 'filter', 'condition': 'value > 10'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 600, 'y': 100}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'filter-1'},
        {'id': 'e2', 'source': 'filter-1', 'target': 'output-1'},
    ]
}

template_store['easy_09_aggregate_sum'] = {
    'id': 'easy_09_aggregate_sum',
    'name': 'Easy 09: Aggregate Sum',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 100, 'y': 100}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': '[1,2,3,4,5]', 'inputType': 'Text', 'inputName': 'input_1'}},
        {'id': 'aggregate-1', 'type': 'aggregate', 'position': {'x': 350, 'y': 100}, 'data': {'id': 'aggregate-1', 'type': 'aggregate', 'function': 'sum'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 600, 'y': 100}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'aggregate-1'},
        {'id': 'e2', 'source': 'aggregate-1', 'target': 'output-1'},
    ]
}

template_store['easy_10_llm_simple'] = {
    'id': 'easy_10_llm_simple',
    'name': 'Easy 10: LLM Simple',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 100, 'y': 100}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': 'What is 2+2?', 'inputType': 'Text', 'inputName': 'input_1'}},
        {'id': 'llm-1', 'type': 'llm', 'position': {'x': 350, 'y': 100}, 'data': {'id': 'llm-1', 'type': 'llm', 'prompt': 'Answer this question: {{input}}', 'model': 'llama-3.3-70b-versatile', 'temperature': 0.7, 'max_tokens': 150}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 600, 'y': 100}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'llm-1'},
        {'id': 'e2', 'source': 'llm-1', 'target': 'output-1'},
    ]
}

# ========== MEDIUM TEMPLATES (10) ==========
# Multiple node combinations, conditional logic, transformations

template_store['medium_01_math_chain'] = {
    'id': 'medium_01_math_chain',
    'name': 'Medium 01: Math Chain',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 50, 'y': 100}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': '10', 'inputType': 'Number', 'inputName': 'input_1'}},
        {'id': 'input-2', 'type': 'customInput', 'position': {'x': 50, 'y': 200}, 'data': {'id': 'input-2', 'type': 'customInput', 'value': '5', 'inputType': 'Number', 'inputName': 'input_2'}},
        {'id': 'math-1', 'type': 'math', 'position': {'x': 250, 'y': 150}, 'data': {'id': 'math-1', 'type': 'math', 'operation': 'add'}},
        {'id': 'math-2', 'type': 'math', 'position': {'x': 450, 'y': 150}, 'data': {'id': 'math-2', 'type': 'math', 'operation': 'multiply'}},
        {'id': 'input-3', 'type': 'customInput', 'position': {'x': 450, 'y': 250}, 'data': {'id': 'input-3', 'type': 'customInput', 'value': '2', 'inputType': 'Number', 'inputName': 'input_3'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 650, 'y': 150}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'math-1', 'targetHandle': 'a'},
        {'id': 'e2', 'source': 'input-2', 'target': 'math-1', 'targetHandle': 'b'},
        {'id': 'e3', 'source': 'math-1', 'target': 'math-2', 'targetHandle': 'a'},
        {'id': 'e4', 'source': 'input-3', 'target': 'math-2', 'targetHandle': 'b'},
        {'id': 'e5', 'source': 'math-2', 'target': 'output-1'},
    ]
}

template_store['medium_02_transform_filter'] = {
    'id': 'medium_02_transform_filter',
    'name': 'Medium 02: Transform then Filter',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 100, 'y': 100}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': '5', 'inputType': 'Number', 'inputName': 'input_1'}},
        {'id': 'transform-1', 'type': 'transform', 'position': {'x': 300, 'y': 100}, 'data': {'id': 'transform-1', 'type': 'transform', 'expression': 'value * 3'}},
        {'id': 'filter-1', 'type': 'filter', 'position': {'x': 500, 'y': 100}, 'data': {'id': 'filter-1', 'type': 'filter', 'condition': 'value > 10'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 700, 'y': 100}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'transform-1'},
        {'id': 'e2', 'source': 'transform-1', 'target': 'filter-1'},
        {'id': 'e3', 'source': 'filter-1', 'target': 'output-1'},
    ]
}

template_store['medium_03_text_llm'] = {
    'id': 'medium_03_text_llm',
    'name': 'Medium 03: Text Template to LLM',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 50, 'y': 100}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': 'Python', 'inputType': 'Text', 'inputName': 'input_1'}},
        {'id': 'text-1', 'type': 'text', 'position': {'x': 250, 'y': 100}, 'data': {'id': 'text-1', 'type': 'text', 'text': 'Explain {{input}} programming language'}},
        {'id': 'llm-1', 'type': 'llm', 'position': {'x': 450, 'y': 100}, 'data': {'id': 'llm-1', 'type': 'llm', 'prompt': '{{input}}', 'model': 'llama-3.3-70b-versatile', 'temperature': 0.7, 'max_tokens': 200}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 650, 'y': 100}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'text-1'},
        {'id': 'e2', 'source': 'text-1', 'target': 'llm-1'},
        {'id': 'e3', 'source': 'llm-1', 'target': 'output-1'},
    ]
}

template_store['medium_04_condition_branch'] = {
    'id': 'medium_04_condition_branch',
    'name': 'Medium 04: Condition Branch',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 100, 'y': 150}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': '15', 'inputType': 'Number', 'inputName': 'input_1'}},
        {'id': 'condition-1', 'type': 'condition', 'position': {'x': 350, 'y': 150}, 'data': {'id': 'condition-1', 'type': 'condition', 'condition': 'value > 10'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 600, 'y': 100}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
        {'id': 'output-2', 'type': 'customOutput', 'position': {'x': 600, 'y': 200}, 'data': {'id': 'output-2', 'type': 'customOutput', 'outputName': 'output_2', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'condition-1'},
        {'id': 'e2', 'source': 'condition-1', 'target': 'output-1', 'sourceHandle': 'true'},
        {'id': 'e3', 'source': 'condition-1', 'target': 'output-2', 'sourceHandle': 'false'},
    ]
}

template_store['medium_05_aggregate_transform'] = {
    'id': 'medium_05_aggregate_transform',
    'name': 'Medium 05: Aggregate then Transform',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 100, 'y': 100}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': '[1,2,3,4,5]', 'inputType': 'Text', 'inputName': 'input_1'}},
        {'id': 'aggregate-1', 'type': 'aggregate', 'position': {'x': 350, 'y': 100}, 'data': {'id': 'aggregate-1', 'type': 'aggregate', 'function': 'sum'}},
        {'id': 'transform-1', 'type': 'transform', 'position': {'x': 550, 'y': 100}, 'data': {'id': 'transform-1', 'type': 'transform', 'expression': 'value * 2'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 750, 'y': 100}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'aggregate-1'},
        {'id': 'e2', 'source': 'aggregate-1', 'target': 'transform-1'},
        {'id': 'e3', 'source': 'transform-1', 'target': 'output-1'},
    ]
}

template_store['medium_06_filter_aggregate'] = {
    'id': 'medium_06_filter_aggregate',
    'name': 'Medium 06: Filter then Aggregate',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 100, 'y': 100}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': '[5,10,15,20,25]', 'inputType': 'Text', 'inputName': 'input_1'}},
        {'id': 'filter-1', 'type': 'filter', 'position': {'x': 350, 'y': 100}, 'data': {'id': 'filter-1', 'type': 'filter', 'condition': 'value > 10'}},
        {'id': 'aggregate-1', 'type': 'aggregate', 'position': {'x': 550, 'y': 100}, 'data': {'id': 'aggregate-1', 'type': 'aggregate', 'function': 'sum'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 750, 'y': 100}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'filter-1'},
        {'id': 'e2', 'source': 'filter-1', 'target': 'aggregate-1'},
        {'id': 'e3', 'source': 'aggregate-1', 'target': 'output-1'},
    ]
}

template_store['medium_07_llm_text'] = {
    'id': 'medium_07_llm_text',
    'name': 'Medium 07: LLM to Text Template',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 100, 'y': 100}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': 'AI', 'inputType': 'Text', 'inputName': 'input_1'}},
        {'id': 'llm-1', 'type': 'llm', 'position': {'x': 350, 'y': 100}, 'data': {'id': 'llm-1', 'type': 'llm', 'prompt': 'What is {{input}}?', 'model': 'llama-3.3-70b-versatile', 'temperature': 0.7, 'max_tokens': 100}},
        {'id': 'text-1', 'type': 'text', 'position': {'x': 550, 'y': 100}, 'data': {'id': 'text-1', 'type': 'text', 'text': 'Answer: {{input}}'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 750, 'y': 100}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'llm-1'},
        {'id': 'e2', 'source': 'llm-1', 'target': 'text-1'},
        {'id': 'e3', 'source': 'text-1', 'target': 'output-1'},
    ]
}

template_store['medium_08_math_condition'] = {
    'id': 'medium_08_math_condition',
    'name': 'Medium 08: Math then Condition',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 50, 'y': 100}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': '8', 'inputType': 'Number', 'inputName': 'input_1'}},
        {'id': 'input-2', 'type': 'customInput', 'position': {'x': 50, 'y': 200}, 'data': {'id': 'input-2', 'type': 'customInput', 'value': '5', 'inputType': 'Number', 'inputName': 'input_2'}},
        {'id': 'math-1', 'type': 'math', 'position': {'x': 250, 'y': 150}, 'data': {'id': 'math-1', 'type': 'math', 'operation': 'add'}},
        {'id': 'condition-1', 'type': 'condition', 'position': {'x': 450, 'y': 150}, 'data': {'id': 'condition-1', 'type': 'condition', 'condition': 'value > 10'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 650, 'y': 100}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
        {'id': 'output-2', 'type': 'customOutput', 'position': {'x': 650, 'y': 200}, 'data': {'id': 'output-2', 'type': 'customOutput', 'outputName': 'output_2', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'math-1', 'targetHandle': 'a'},
        {'id': 'e2', 'source': 'input-2', 'target': 'math-1', 'targetHandle': 'b'},
        {'id': 'e3', 'source': 'math-1', 'target': 'condition-1'},
        {'id': 'e4', 'source': 'condition-1', 'target': 'output-1', 'sourceHandle': 'true'},
        {'id': 'e5', 'source': 'condition-1', 'target': 'output-2', 'sourceHandle': 'false'},
    ]
}

template_store['medium_09_transform_math'] = {
    'id': 'medium_09_transform_math',
    'name': 'Medium 09: Transform then Math',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 50, 'y': 100}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': '5', 'inputType': 'Number', 'inputName': 'input_1'}},
        {'id': 'input-2', 'type': 'customInput', 'position': {'x': 50, 'y': 200}, 'data': {'id': 'input-2', 'type': 'customInput', 'value': '3', 'inputType': 'Number', 'inputName': 'input_2'}},
        {'id': 'transform-1', 'type': 'transform', 'position': {'x': 250, 'y': 100}, 'data': {'id': 'transform-1', 'type': 'transform', 'expression': 'value * 2'}},
        {'id': 'math-1', 'type': 'math', 'position': {'x': 450, 'y': 150}, 'data': {'id': 'math-1', 'type': 'math', 'operation': 'add'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 650, 'y': 150}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'transform-1'},
        {'id': 'e2', 'source': 'transform-1', 'target': 'math-1', 'targetHandle': 'a'},
        {'id': 'e3', 'source': 'input-2', 'target': 'math-1', 'targetHandle': 'b'},
        {'id': 'e4', 'source': 'math-1', 'target': 'output-1'},
    ]
}

template_store['medium_10_sentiment_analysis'] = {
    'id': 'medium_10_sentiment_analysis',
    'name': 'Medium 10: Sentiment Analysis',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 100, 'y': 150}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': 'I love this product!', 'inputType': 'Text', 'inputName': 'input_1'}},
        {'id': 'llm-1', 'type': 'llm', 'position': {'x': 350, 'y': 150}, 'data': {'id': 'llm-1', 'type': 'llm', 'prompt': 'Analyze sentiment: {{input}}. Reply with only "positive", "negative", or "neutral"', 'model': 'llama-3.3-70b-versatile', 'temperature': 0.3, 'max_tokens': 10}},
        {'id': 'condition-1', 'type': 'condition', 'position': {'x': 550, 'y': 150}, 'data': {'id': 'condition-1', 'type': 'condition', 'condition': 'value.toLowerCase().includes("positive")'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 750, 'y': 100}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
        {'id': 'output-2', 'type': 'customOutput', 'position': {'x': 750, 'y': 200}, 'data': {'id': 'output-2', 'type': 'customOutput', 'outputName': 'output_2', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'llm-1'},
        {'id': 'e2', 'source': 'llm-1', 'target': 'condition-1'},
        {'id': 'e3', 'source': 'condition-1', 'target': 'output-1', 'sourceHandle': 'true'},
        {'id': 'e4', 'source': 'condition-1', 'target': 'output-2', 'sourceHandle': 'false'},
    ]
}

# ========== COMPLEX TEMPLATES (10) ==========
# Advanced pipelines with multiple branches, complex data flows

template_store['complex_01_data_pipeline'] = {
    'id': 'complex_01_data_pipeline',
    'name': 'Complex 01: Full Data Pipeline',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 50, 'y': 150}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': '[1,2,3,4,5,6,7,8,9,10]', 'inputType': 'Text', 'inputName': 'input_1'}},
        {'id': 'filter-1', 'type': 'filter', 'position': {'x': 250, 'y': 150}, 'data': {'id': 'filter-1', 'type': 'filter', 'condition': 'value > 5'}},
        {'id': 'transform-1', 'type': 'transform', 'position': {'x': 450, 'y': 150}, 'data': {'id': 'transform-1', 'type': 'transform', 'expression': 'value * 2'}},
        {'id': 'aggregate-1', 'type': 'aggregate', 'position': {'x': 650, 'y': 150}, 'data': {'id': 'aggregate-1', 'type': 'aggregate', 'function': 'sum'}},
        {'id': 'math-1', 'type': 'math', 'position': {'x': 850, 'y': 100}, 'data': {'id': 'math-1', 'type': 'math', 'operation': 'divide'}},
        {'id': 'input-2', 'type': 'customInput', 'position': {'x': 850, 'y': 200}, 'data': {'id': 'input-2', 'type': 'customInput', 'value': '2', 'inputType': 'Number', 'inputName': 'input_2'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 1050, 'y': 150}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'filter-1'},
        {'id': 'e2', 'source': 'filter-1', 'target': 'transform-1'},
        {'id': 'e3', 'source': 'transform-1', 'target': 'aggregate-1'},
        {'id': 'e4', 'source': 'aggregate-1', 'target': 'math-1', 'targetHandle': 'a'},
        {'id': 'e5', 'source': 'input-2', 'target': 'math-1', 'targetHandle': 'b'},
        {'id': 'e6', 'source': 'math-1', 'target': 'output-1'},
    ]
}

template_store['complex_02_parallel_processing'] = {
    'id': 'complex_02_parallel_processing',
    'name': 'Complex 02: Parallel Processing',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 100, 'y': 200}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': '10', 'inputType': 'Number', 'inputName': 'input_1'}},
        {'id': 'transform-1', 'type': 'transform', 'position': {'x': 300, 'y': 100}, 'data': {'id': 'transform-1', 'type': 'transform', 'expression': 'value * 2'}},
        {'id': 'transform-2', 'type': 'transform', 'position': {'x': 300, 'y': 200}, 'data': {'id': 'transform-2', 'type': 'transform', 'expression': 'value * 3'}},
        {'id': 'transform-3', 'type': 'transform', 'position': {'x': 300, 'y': 300}, 'data': {'id': 'transform-3', 'type': 'transform', 'expression': 'value * 4'}},
        {'id': 'math-1', 'type': 'math', 'position': {'x': 500, 'y': 150}, 'data': {'id': 'math-1', 'type': 'math', 'operation': 'add'}},
        {'id': 'math-2', 'type': 'math', 'position': {'x': 500, 'y': 250}, 'data': {'id': 'math-2', 'type': 'math', 'operation': 'add'}},
        {'id': 'math-3', 'type': 'math', 'position': {'x': 700, 'y': 200}, 'data': {'id': 'math-3', 'type': 'math', 'operation': 'add'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 900, 'y': 200}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'transform-1'},
        {'id': 'e2', 'source': 'input-1', 'target': 'transform-2'},
        {'id': 'e3', 'source': 'input-1', 'target': 'transform-3'},
        {'id': 'e4', 'source': 'transform-1', 'target': 'math-1', 'targetHandle': 'a'},
        {'id': 'e5', 'source': 'transform-2', 'target': 'math-1', 'targetHandle': 'b'},
        {'id': 'e6', 'source': 'transform-2', 'target': 'math-2', 'targetHandle': 'a'},
        {'id': 'e7', 'source': 'transform-3', 'target': 'math-2', 'targetHandle': 'b'},
        {'id': 'e8', 'source': 'math-1', 'target': 'math-3', 'targetHandle': 'a'},
        {'id': 'e9', 'source': 'math-2', 'target': 'math-3', 'targetHandle': 'b'},
        {'id': 'e10', 'source': 'math-3', 'target': 'output-1'},
    ]
}

template_store['complex_03_conditional_workflow'] = {
    'id': 'complex_03_conditional_workflow',
    'name': 'Complex 03: Conditional Workflow',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 100, 'y': 200}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': '15', 'inputType': 'Number', 'inputName': 'input_1'}},
        {'id': 'condition-1', 'type': 'condition', 'position': {'x': 300, 'y': 200}, 'data': {'id': 'condition-1', 'type': 'condition', 'condition': 'value > 10'}},
        {'id': 'transform-1', 'type': 'transform', 'position': {'x': 500, 'y': 100}, 'data': {'id': 'transform-1', 'type': 'transform', 'expression': 'value * 2'}},
        {'id': 'transform-2', 'type': 'transform', 'position': {'x': 500, 'y': 300}, 'data': {'id': 'transform-2', 'type': 'transform', 'expression': 'value / 2'}},
        {'id': 'math-1', 'type': 'math', 'position': {'x': 700, 'y': 150}, 'data': {'id': 'math-1', 'type': 'math', 'operation': 'add'}},
        {'id': 'math-2', 'type': 'math', 'position': {'x': 700, 'y': 250}, 'data': {'id': 'math-2', 'type': 'math', 'operation': 'subtract'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 900, 'y': 150}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
        {'id': 'output-2', 'type': 'customOutput', 'position': {'x': 900, 'y': 250}, 'data': {'id': 'output-2', 'type': 'customOutput', 'outputName': 'output_2', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'condition-1'},
        {'id': 'e2', 'source': 'condition-1', 'target': 'transform-1', 'sourceHandle': 'true'},
        {'id': 'e3', 'source': 'condition-1', 'target': 'transform-2', 'sourceHandle': 'false'},
        {'id': 'e4', 'source': 'transform-1', 'target': 'math-1', 'targetHandle': 'a'},
        {'id': 'e5', 'source': 'input-1', 'target': 'math-1', 'targetHandle': 'b'},
        {'id': 'e6', 'source': 'transform-2', 'target': 'math-2', 'targetHandle': 'a'},
        {'id': 'e7', 'source': 'input-1', 'target': 'math-2', 'targetHandle': 'b'},
        {'id': 'e8', 'source': 'math-1', 'target': 'output-1'},
        {'id': 'e9', 'source': 'math-2', 'target': 'output-2'},
    ]
}

template_store['complex_04_llm_analysis'] = {
    'id': 'complex_04_llm_analysis',
    'name': 'Complex 04: LLM Analysis Pipeline',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 100, 'y': 150}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': 'The weather is great today', 'inputType': 'Text', 'inputName': 'input_1'}},
        {'id': 'text-1', 'type': 'text', 'position': {'x': 300, 'y': 150}, 'data': {'id': 'text-1', 'type': 'text', 'text': 'Analyze: {{input}}'}},
        {'id': 'llm-1', 'type': 'llm', 'position': {'x': 500, 'y': 150}, 'data': {'id': 'llm-1', 'type': 'llm', 'prompt': '{{input}}', 'model': 'llama-3.3-70b-versatile', 'temperature': 0.7, 'max_tokens': 100}},
        {'id': 'text-2', 'type': 'text', 'position': {'x': 700, 'y': 150}, 'data': {'id': 'text-2', 'type': 'text', 'text': 'Result: {{input}}'}},
        {'id': 'filter-1', 'type': 'filter', 'position': {'x': 900, 'y': 100}, 'data': {'id': 'filter-1', 'type': 'filter', 'condition': 'value.length > 10'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 1100, 'y': 100}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
        {'id': 'output-2', 'type': 'customOutput', 'position': {'x': 1100, 'y': 200}, 'data': {'id': 'output-2', 'type': 'customOutput', 'outputName': 'output_2', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'text-1'},
        {'id': 'e2', 'source': 'text-1', 'target': 'llm-1'},
        {'id': 'e3', 'source': 'llm-1', 'target': 'text-2'},
        {'id': 'e4', 'source': 'text-2', 'target': 'filter-1'},
        {'id': 'e5', 'source': 'filter-1', 'target': 'output-1'},
        {'id': 'e6', 'source': 'text-2', 'target': 'output-2'},
    ]
}

template_store['complex_05_multi_branch'] = {
    'id': 'complex_05_multi_branch',
    'name': 'Complex 05: Multi-Branch Pipeline',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 100, 'y': 250}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': '20', 'inputType': 'Number', 'inputName': 'input_1'}},
        {'id': 'condition-1', 'type': 'condition', 'position': {'x': 300, 'y': 250}, 'data': {'id': 'condition-1', 'type': 'condition', 'condition': 'value > 15'}},
        {'id': 'math-1', 'type': 'math', 'position': {'x': 500, 'y': 100}, 'data': {'id': 'math-1', 'type': 'math', 'operation': 'multiply'}},
        {'id': 'math-2', 'type': 'math', 'position': {'x': 500, 'y': 250}, 'data': {'id': 'math-2', 'type': 'math', 'operation': 'add'}},
        {'id': 'math-3', 'type': 'math', 'position': {'x': 500, 'y': 400}, 'data': {'id': 'math-3', 'type': 'math', 'operation': 'subtract'}},
        {'id': 'input-2', 'type': 'customInput', 'position': {'x': 500, 'y': 50}, 'data': {'id': 'input-2', 'type': 'customInput', 'value': '2', 'inputType': 'Number', 'inputName': 'input_2'}},
        {'id': 'input-3', 'type': 'customInput', 'position': {'x': 500, 'y': 500}, 'data': {'id': 'input-3', 'type': 'customInput', 'value': '5', 'inputType': 'Number', 'inputName': 'input_3'}},
        {'id': 'aggregate-1', 'type': 'aggregate', 'position': {'x': 700, 'y': 250}, 'data': {'id': 'aggregate-1', 'type': 'aggregate', 'function': 'sum'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 900, 'y': 250}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'condition-1'},
        {'id': 'e2', 'source': 'condition-1', 'target': 'math-1', 'sourceHandle': 'true'},
        {'id': 'e3', 'source': 'condition-1', 'target': 'math-2', 'sourceHandle': 'false'},
        {'id': 'e4', 'source': 'input-1', 'target': 'math-3'},
        {'id': 'e5', 'source': 'input-2', 'target': 'math-1', 'targetHandle': 'b'},
        {'id': 'e6', 'source': 'input-1', 'target': 'math-2', 'targetHandle': 'b'},
        {'id': 'e7', 'source': 'input-3', 'target': 'math-3', 'targetHandle': 'b'},
        {'id': 'e8', 'source': 'math-1', 'target': 'aggregate-1'},
        {'id': 'e9', 'source': 'math-2', 'target': 'aggregate-1'},
        {'id': 'e10', 'source': 'math-3', 'target': 'aggregate-1'},
        {'id': 'e11', 'source': 'aggregate-1', 'target': 'output-1'},
    ]
}

template_store['complex_06_text_processing'] = {
    'id': 'complex_06_text_processing',
    'name': 'Complex 06: Text Processing Chain',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 100, 'y': 150}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': 'Hello', 'inputType': 'Text', 'inputName': 'input_1'}},
        {'id': 'input-2', 'type': 'customInput', 'position': {'x': 100, 'y': 250}, 'data': {'id': 'input-2', 'type': 'customInput', 'value': 'World', 'inputType': 'Text', 'inputName': 'input_2'}},
        {'id': 'text-1', 'type': 'text', 'position': {'x': 300, 'y': 150}, 'data': {'id': 'text-1', 'type': 'text', 'text': '{{input}}'}},
        {'id': 'text-2', 'type': 'text', 'position': {'x': 300, 'y': 250}, 'data': {'id': 'text-2', 'type': 'text', 'text': '{{input}}'}},
        {'id': 'text-3', 'type': 'text', 'position': {'x': 500, 'y': 200}, 'data': {'id': 'text-3', 'type': 'text', 'text': '{{input}} {{input}}'}},
        {'id': 'llm-1', 'type': 'llm', 'position': {'x': 700, 'y': 200}, 'data': {'id': 'llm-1', 'type': 'llm', 'prompt': 'Capitalize: {{input}}', 'model': 'llama-3.3-70b-versatile', 'temperature': 0.7, 'max_tokens': 50}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 900, 'y': 200}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'text-1'},
        {'id': 'e2', 'source': 'input-2', 'target': 'text-2'},
        {'id': 'e3', 'source': 'text-1', 'target': 'text-3'},
        {'id': 'e4', 'source': 'text-2', 'target': 'text-3'},
        {'id': 'e5', 'source': 'text-3', 'target': 'llm-1'},
        {'id': 'e6', 'source': 'llm-1', 'target': 'output-1'},
    ]
}

template_store['complex_07_data_aggregation'] = {
    'id': 'complex_07_data_aggregation',
    'name': 'Complex 07: Data Aggregation Flow',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 100, 'y': 200}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': '[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]', 'inputType': 'Text', 'inputName': 'input_1'}},
        {'id': 'filter-1', 'type': 'filter', 'position': {'x': 300, 'y': 150}, 'data': {'id': 'filter-1', 'type': 'filter', 'condition': 'value > 5'}},
        {'id': 'filter-2', 'type': 'filter', 'position': {'x': 300, 'y': 250}, 'data': {'id': 'filter-2', 'type': 'filter', 'condition': 'value <= 5'}},
        {'id': 'aggregate-1', 'type': 'aggregate', 'position': {'x': 500, 'y': 150}, 'data': {'id': 'aggregate-1', 'type': 'aggregate', 'function': 'sum'}},
        {'id': 'aggregate-2', 'type': 'aggregate', 'position': {'x': 500, 'y': 250}, 'data': {'id': 'aggregate-2', 'type': 'aggregate', 'function': 'sum'}},
        {'id': 'math-1', 'type': 'math', 'position': {'x': 700, 'y': 200}, 'data': {'id': 'math-1', 'type': 'math', 'operation': 'add'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 900, 'y': 200}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'filter-1'},
        {'id': 'e2', 'source': 'input-1', 'target': 'filter-2'},
        {'id': 'e3', 'source': 'filter-1', 'target': 'aggregate-1'},
        {'id': 'e4', 'source': 'filter-2', 'target': 'aggregate-2'},
        {'id': 'e5', 'source': 'aggregate-1', 'target': 'math-1', 'targetHandle': 'a'},
        {'id': 'e6', 'source': 'aggregate-2', 'target': 'math-1', 'targetHandle': 'b'},
        {'id': 'e7', 'source': 'math-1', 'target': 'output-1'},
    ]
}

template_store['complex_08_llm_qa'] = {
    'id': 'complex_08_llm_qa',
    'name': 'Complex 08: LLM Q&A System',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 50, 'y': 150}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': 'Python is a programming language', 'inputType': 'Text', 'inputName': 'input_1'}},
        {'id': 'input-2', 'type': 'customInput', 'position': {'x': 50, 'y': 250}, 'data': {'id': 'input-2', 'type': 'customInput', 'value': 'What is Python?', 'inputType': 'Text', 'inputName': 'input_2'}},
        {'id': 'text-1', 'type': 'text', 'position': {'x': 300, 'y': 150}, 'data': {'id': 'text-1', 'type': 'text', 'text': 'Context: {{input}}'}},
        {'id': 'text-2', 'type': 'text', 'position': {'x': 300, 'y': 250}, 'data': {'id': 'text-2', 'type': 'text', 'text': 'Question: {{input}}'}},
        {'id': 'text-3', 'type': 'text', 'position': {'x': 500, 'y': 200}, 'data': {'id': 'text-3', 'type': 'text', 'text': '{{input}}\n\n{{input}}'}},
        {'id': 'llm-1', 'type': 'llm', 'position': {'x': 700, 'y': 200}, 'data': {'id': 'llm-1', 'type': 'llm', 'prompt': '{{input}}', 'model': 'llama-3.3-70b-versatile', 'temperature': 0.7, 'max_tokens': 150}},
        {'id': 'text-4', 'type': 'text', 'position': {'x': 900, 'y': 200}, 'data': {'id': 'text-4', 'type': 'text', 'text': 'Answer: {{input}}'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 1100, 'y': 200}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'text-1'},
        {'id': 'e2', 'source': 'input-2', 'target': 'text-2'},
        {'id': 'e3', 'source': 'text-1', 'target': 'text-3'},
        {'id': 'e4', 'source': 'text-2', 'target': 'text-3'},
        {'id': 'e5', 'source': 'text-3', 'target': 'llm-1'},
        {'id': 'e6', 'source': 'llm-1', 'target': 'text-4'},
        {'id': 'e7', 'source': 'text-4', 'target': 'output-1'},
    ]
}

template_store['complex_09_mixed_operations'] = {
    'id': 'complex_09_mixed_operations',
    'name': 'Complex 09: Mixed Operations',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 50, 'y': 200}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': '10', 'inputType': 'Number', 'inputName': 'input_1'}},
        {'id': 'transform-1', 'type': 'transform', 'position': {'x': 250, 'y': 100}, 'data': {'id': 'transform-1', 'type': 'transform', 'expression': 'value * 2'}},
        {'id': 'transform-2', 'type': 'transform', 'position': {'x': 250, 'y': 200}, 'data': {'id': 'transform-2', 'type': 'transform', 'expression': 'value * 3'}},
        {'id': 'transform-3', 'type': 'transform', 'position': {'x': 250, 'y': 300}, 'data': {'id': 'transform-3', 'type': 'transform', 'expression': 'value * 4'}},
        {'id': 'filter-1', 'type': 'filter', 'position': {'x': 450, 'y': 100}, 'data': {'id': 'filter-1', 'type': 'filter', 'condition': 'value > 15'}},
        {'id': 'filter-2', 'type': 'filter', 'position': {'x': 450, 'y': 200}, 'data': {'id': 'filter-2', 'type': 'filter', 'condition': 'value > 20'}},
        {'id': 'math-1', 'type': 'math', 'position': {'x': 650, 'y': 150}, 'data': {'id': 'math-1', 'type': 'math', 'operation': 'add'}},
        {'id': 'aggregate-1', 'type': 'aggregate', 'position': {'x': 850, 'y': 150}, 'data': {'id': 'aggregate-1', 'type': 'aggregate', 'function': 'sum'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 1050, 'y': 150}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'transform-1'},
        {'id': 'e2', 'source': 'input-1', 'target': 'transform-2'},
        {'id': 'e3', 'source': 'input-1', 'target': 'transform-3'},
        {'id': 'e4', 'source': 'transform-1', 'target': 'filter-1'},
        {'id': 'e5', 'source': 'transform-2', 'target': 'filter-2'},
        {'id': 'e6', 'source': 'filter-1', 'target': 'math-1', 'targetHandle': 'a'},
        {'id': 'e7', 'source': 'filter-2', 'target': 'math-1', 'targetHandle': 'b'},
        {'id': 'e8', 'source': 'math-1', 'target': 'aggregate-1'},
        {'id': 'e9', 'source': 'aggregate-1', 'target': 'output-1'},
    ]
}

template_store['complex_10_full_stack'] = {
    'id': 'complex_10_full_stack',
    'name': 'Complex 10: Full Stack Pipeline',
    'nodes': [
        {'id': 'input-1', 'type': 'customInput', 'position': {'x': 50, 'y': 250}, 'data': {'id': 'input-1', 'type': 'customInput', 'value': '15', 'inputType': 'Number', 'inputName': 'input_1'}},
        {'id': 'condition-1', 'type': 'condition', 'position': {'x': 250, 'y': 250}, 'data': {'id': 'condition-1', 'type': 'condition', 'condition': 'value > 10'}},
        {'id': 'transform-1', 'type': 'transform', 'position': {'x': 450, 'y': 150}, 'data': {'id': 'transform-1', 'type': 'transform', 'expression': 'value * 2'}},
        {'id': 'transform-2', 'type': 'transform', 'position': {'x': 450, 'y': 350}, 'data': {'id': 'transform-2', 'type': 'transform', 'expression': 'value / 2'}},
        {'id': 'math-1', 'type': 'math', 'position': {'x': 650, 'y': 150}, 'data': {'id': 'math-1', 'type': 'math', 'operation': 'add'}},
        {'id': 'math-2', 'type': 'math', 'position': {'x': 650, 'y': 350}, 'data': {'id': 'math-2', 'type': 'math', 'operation': 'subtract'}},
        {'id': 'input-2', 'type': 'customInput', 'position': {'x': 650, 'y': 50}, 'data': {'id': 'input-2', 'type': 'customInput', 'value': '5', 'inputType': 'Number', 'inputName': 'input_2'}},
        {'id': 'filter-1', 'type': 'filter', 'position': {'x': 850, 'y': 200}, 'data': {'id': 'filter-1', 'type': 'filter', 'condition': 'value > 20'}},
        {'id': 'aggregate-1', 'type': 'aggregate', 'position': {'x': 1050, 'y': 200}, 'data': {'id': 'aggregate-1', 'type': 'aggregate', 'function': 'sum'}},
        {'id': 'text-1', 'type': 'text', 'position': {'x': 1250, 'y': 200}, 'data': {'id': 'text-1', 'type': 'text', 'text': 'Result: {{input}}'}},
        {'id': 'output-1', 'type': 'customOutput', 'position': {'x': 1450, 'y': 200}, 'data': {'id': 'output-1', 'type': 'customOutput', 'outputName': 'output_1', 'outputType': 'Text'}},
    ],
    'edges': [
        {'id': 'e1', 'source': 'input-1', 'target': 'condition-1'},
        {'id': 'e2', 'source': 'condition-1', 'target': 'transform-1', 'sourceHandle': 'true'},
        {'id': 'e3', 'source': 'condition-1', 'target': 'transform-2', 'sourceHandle': 'false'},
        {'id': 'e4', 'source': 'transform-1', 'target': 'math-1', 'targetHandle': 'a'},
        {'id': 'e5', 'source': 'input-2', 'target': 'math-1', 'targetHandle': 'b'},
        {'id': 'e6', 'source': 'transform-2', 'target': 'math-2', 'targetHandle': 'a'},
        {'id': 'e7', 'source': 'input-2', 'target': 'math-2', 'targetHandle': 'b'},
        {'id': 'e8', 'source': 'math-1', 'target': 'filter-1'},
        {'id': 'e9', 'source': 'math-2', 'target': 'filter-1'},
        {'id': 'e10', 'source': 'filter-1', 'target': 'aggregate-1'},
        {'id': 'e11', 'source': 'aggregate-1', 'target': 'text-1'},
        {'id': 'e12', 'source': 'text-1', 'target': 'output-1'},
    ]
}


@app.websocket('/ws')
async def websocket_endpoint(websocket: WebSocket):
    # Accept connection and read optional room query param
    await websocket.accept()
    params = websocket.query_params
    room = params.get('room', 'default')
    if room not in rooms:
        rooms[room] = set()
    rooms[room].add(websocket)

    try:
        while True:
            data = await websocket.receive_text()
            # Broadcast incoming message to other clients in same room
            for conn in list(rooms.get(room, [])):
                if conn is websocket:
                    continue
                try:
                    await conn.send_text(data)
                except Exception:
                    # ignore send errors
                    pass
    except WebSocketDisconnect:
        # remove from room
        rooms.get(room, set()).discard(websocket)
    except Exception:
        rooms.get(room, set()).discard(websocket)

class Node(BaseModel):
    id: str
    type: str
    position: Dict[str, float]
    data: Dict[str, Any]

class Edge(BaseModel):
    id: str
    source: str
    target: str

class Pipeline(BaseModel):
    nodes: List[Node]
    edges: List[Edge]

@app.get('/')
def read_root():
    return {'Ping': 'Pong'}

@app.get('/health')
def health_check():
    """Check if API key is loaded"""
    api_key = os.environ.get("GROQ_API_KEY")
    return {
        'status': 'ok',
        'groq_api_key_loaded': bool(api_key),
        'api_key_preview': f"{api_key[:10]}..." if api_key else None
    }


@app.post('/share')
def create_share(pipeline: Pipeline):
    """
    Create a shareable snapshot of the pipeline and return an id.
    """
    sid = uuid4().hex[:8]
    shared_store[sid] = {'nodes': [n.dict() for n in pipeline.nodes], 'edges': [e.dict() for e in pipeline.edges]}
    return {'id': sid}


@app.get('/share/{share_id}')
def get_share(share_id: str):
    data = shared_store.get(share_id)
    if not data:
        raise HTTPException(status_code=404, detail="Share not found")
    return data


@app.post('/templates')
def create_template(pipeline: Pipeline, name: str = 'template'):
    tid = uuid4().hex[:8]
    template_store[tid] = {'id': tid, 'name': name, 'nodes': [n.dict() for n in pipeline.nodes], 'edges': [e.dict() for e in pipeline.edges]}
    return {'id': tid}


@app.get('/templates')
def list_templates():
    return {'templates': list(template_store.values())}


@app.get('/templates/{template_id}')
def get_template(template_id: str):
    t = template_store.get(template_id)
    if not t:
        raise HTTPException(status_code=404, detail="Template not found")
    return t

from groq import Groq

class LLMRequest(BaseModel):
    prompt: str
    model: str = "llama-3.3-70b-versatile"
    temperature: float = 0.7
    max_tokens: int = 150

@app.post('/llm/generate')
async def generate_llm_response(request: LLMRequest):
    """
    Generate a response from Groq API.
    """
    # Get API key from environment variable (secure method)
    # Set GROQ_API_KEY in your .env file or environment variables
    api_key = os.environ.get("GROQ_API_KEY")

    if not api_key:
        raise HTTPException(
            status_code=500, 
            detail="Groq API key not found. Please set the GROQ_API_KEY environment variable or add it to your .env file. See .env.example for instructions."
        )
    
    # Initialize Groq client
    client = Groq(api_key=api_key)

    try:
        # Create chat completion using Groq API (OpenAI-compatible interface)
        chat_completion = client.chat.completions.create(
            messages=[
                {
                    "role": "user",
                    "content": request.prompt,
                }
            ],
            model=request.model,
            temperature=request.temperature,
            max_tokens=request.max_tokens,
        )
        
        # Extract response text
        if chat_completion.choices and len(chat_completion.choices) > 0:
            response_text = chat_completion.choices[0].message.content
            return {"response": response_text}
        else:
            raise HTTPException(status_code=500, detail="Empty response from Groq API")
            
    except Exception as e:
        error_str = str(e)
        # Handle specific Groq API errors
        if "429" in error_str or "quota" in error_str.lower() or "rate limit" in error_str.lower():
            raise HTTPException(status_code=429, detail=f"Groq API rate limit exceeded: {error_str}")
        elif "401" in error_str or "authentication" in error_str.lower() or "invalid api key" in error_str.lower() or "unauthorized" in error_str.lower():
            raise HTTPException(status_code=401, detail=f"Groq API authentication error: Invalid API key. Please check your GROQ_API_KEY.")
        elif "403" in error_str or "permission" in error_str.lower():
            raise HTTPException(status_code=403, detail=f"Groq API permission error: {error_str}")
        else:
            # General fallback for other errors
            raise HTTPException(status_code=500, detail=f"Groq API error: {type(e).__name__} - {error_str}")

@app.post('/pipelines/parse')
def parse_pipeline(pipeline: Pipeline):
    """
    Parse a pipeline and validate if it's a DAG (Directed Acyclic Graph).
    Returns the number of nodes, edges, and whether the graph is acyclic.
    """
    num_nodes = len(pipeline.nodes)
    num_edges = len(pipeline.edges)

    # Handle empty pipeline
    if num_nodes == 0:
        return {'num_nodes': 0, 'num_edges': 0, 'is_dag': True}

    # Build adjacency list and in-degree count for DAG detection
    # Using Kahn's algorithm (Topological Sort)
    adj = {node.id: [] for node in pipeline.nodes}
    in_degree = {node.id: 0 for node in pipeline.nodes}

    # Build graph from edges
    for edge in pipeline.edges:
        # Validate that source and target nodes exist
        if edge.source in adj and edge.target in adj:
            adj[edge.source].append(edge.target)
            in_degree[edge.target] += 1

    # Find all nodes with no incoming edges (starting points)
    queue = [node_id for node_id in in_degree if in_degree[node_id] == 0]
    
    # Process nodes in topological order
    count = 0
    while queue:
        node_id = queue.pop(0)
        count += 1
        # Process all neighbors
        for neighbor in adj.get(node_id, []):
            in_degree[neighbor] -= 1
            if in_degree[neighbor] == 0:
                queue.append(neighbor)
    
    # If we processed all nodes, it's a DAG (no cycles)
    # If count < num_nodes, there are cycles
    is_dag = count == num_nodes

    return {
        'num_nodes': num_nodes,
        'num_edges': num_edges,
        'is_dag': is_dag
    }
