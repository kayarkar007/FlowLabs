# VectorShift Pipeline Builder

A visual pipeline builder for creating and executing data processing workflows with drag-and-drop nodes.

## 🚀 Quick Start

### Prerequisites
- Node.js (v14 or higher)
- Python (v3.8 or higher)
- npm and pip

### Installation

1. **Backend Setup:**
   ```bash
   cd backend
   pip install -r requirements.txt
   ```

2. **Frontend Setup:**
   ```bash
   cd frontend
   
   
   ```

3. **API Key Setup (Optional):**
   - Copy `.env.example` to `.env`
   - Add your Groq API key for LLM features

### Running the Application

1. **Start Backend:**
   ```bash
   cd backend
   python -m uvicorn main:app --reload
   ```

2. **Start Frontend:**
   ```bash
   cd frontend
   npm start
   ```

3. **Open Browser:**
   - Frontend: http://localhost:3000
   - Backend API: http://localhost:8000
   - API Docs: http://localhost:8000/docs

## 🎯 Features

- **Visual Pipeline Builder:** Drag-and-drop interface for creating workflows
- **Node Types:** Input, Output, Text, Math, Filter, Transform, Condition, Aggregate, LLM
- **Real-time Execution:** Pipelines execute automatically as you build
- **Theme Support:** Light and dark mode
- **Collaboration:** Real-time multi-user editing via WebSocket
- **Template System:** Pre-built pipeline templates
- **DAG Validation:** Ensures pipelines are valid directed acyclic graphs

## 📖 Usage

1. **Create Nodes:** Drag node types from the toolbar to the canvas
2. **Configure Nodes:** Click nodes to edit their properties
3. **Connect Nodes:** Drag from output handles to input handles
4. **View Results:** Output nodes show pipeline results in real-time

## 🔧 Node Types

| Node Type | Description | Use Case |
|-----------|-------------|----------|
| **Input** | Data source | Provide input values |
| **Output** | Display results | Show final output |
| **Text** | Template processing | String formatting with variables |
| **Math** | Mathematical operations | Add, subtract, multiply, divide |
| **Filter** | Data filtering | Filter data based on conditions |
| **Transform** | Data transformation | Apply expressions to data |
| **Condition** | Conditional logic | Branch pipelines based on conditions |
| **Aggregate** | Data aggregation | Sum, count, average operations |
| **LLM** | AI processing | Generate text using language models |

## 🤝 Collaboration

- Share pipelines via unique URLs
- Real-time collaboration in rooms
- Template sharing and reuse

## 📚 API Documentation

Full API documentation available at http://localhost:8000/docs

## 🐛 Troubleshooting

- **Port conflicts:** Change ports if 3000/8000 are in use
- **CORS errors:** Ensure backend is running before frontend
- **LLM features:** Requires valid Groq API key in `.env`

## 📄 License

MIT License
