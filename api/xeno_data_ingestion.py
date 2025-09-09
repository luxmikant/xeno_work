"""
Xeno CRM - Data Ingestion API
Secure REST APIs for ingesting customers and orders data with mock data storage
"""

from fastapi import FastAPI, HTTPException, Depends, status, Security
from fastapi.security import APIKeyHeader, OAuth2AuthorizationCodeBearer
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, EmailStr, Field, validator
from typing import Optional, List, Dict, Any
from datetime import datetime, timedelta
from enum import Enum
import uuid
import random
import json
import logging
from contextlib import asynccontextmanager

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Mock data storage (in production, use a real database)
mock_customers = []
mock_orders = []

# Initialize with some mock data
def initialize_mock_data():
    # Create some mock customers
    customers_data = [
        {
            "id": "550e8400-e29b-41d4-a716-446655440000",
            "email": "mohit.sharma@example.com",
            "first_name": "Mohit",
            "last_name": "Sharma",
            "phone": "+919876543210",
            "tier": "premium",
            "created_at": "2023-01-15T10:30:00Z",
            "updated_at": "2023-12-01T14:22:00Z",
            "total_spent": 12500.00,
            "visits": 5,
            "last_visit": "2023-12-01T14:22:00Z"
        },
        {
            "id": "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
            "email": "priya.patel@example.com",
            "first_name": "Priya",
            "last_name": "Patel",
            "phone": "+919912345678",
            "tier": "basic",
            "created_at": "2023-03-22T09:15:00Z",
            "updated_at": "2023-11-15T16:45:00Z",
            "total_spent": 8500.00,
            "visits": 3,
            "last_visit": "2023-11-15T16:45:00Z"
        },
        {
            "id": "6ba7b811-9dad-11d1-80b4-00c04fd430c9",
            "email": "rahul.kumar@example.com",
            "first_name": "Rahul",
            "last_name": "Kumar",
            "phone": "+919887766554",
            "tier": "enterprise",
            "created_at": "2022-11-05T14:20:00Z",
            "updated_at": "2023-10-30T11:30:00Z",
            "total_spent": 45000.00,
            "visits": 12,
            "last_visit": "2023-10-30T11:30:00Z"
        },
        {
            "id": "6ba7b812-9dad-11d1-80b4-00c04fd430c0",
            "email": "neha.gupta@example.com",
            "first_name": "Neha",
            "last_name": "Gupta",
            "phone": "+919776655443",
            "tier": "basic",
            "created_at": "2023-08-12T16:40:00Z",
            "updated_at": "2023-09-28T13:15:00Z",
            "total_spent": 3200.00,
            "visits": 2,
            "last_visit": "2023-09-28T13:15:00Z"
        },
        {
            "id": "6ba7b813-9dad-11d1-80b4-00c04fd430c1",
            "email": "vikram.singh@example.com",
            "first_name": "Vikram",
            "last_name": "Singh",
            "phone": "+919665544332",
            "tier": "premium",
            "created_at": "2023-05-18T11:25:00Z",
            "updated_at": "2023-12-05T09:45:00Z",
            "total_spent": 18700.00,
            "visits": 7,
            "last_visit": "2023-12-05T09:45:00Z"
        }
    ]
    
    # Create some mock orders
    orders_data = [
        {
            "id": "ord_001",
            "customer_id": "550e8400-e29b-41d4-a716-446655440000",
            "items": [
                {"product_id": "prod_001", "product_name": "Premium Laptop", "quantity": 1, "price": 85000.00},
                {"product_id": "prod_005", "product_name": "Wireless Mouse", "quantity": 1, "price": 1200.00}
            ],
            "total_amount": 86200.00,
            "status": "delivered",
            "shipping_address": {
                "street": "123 Tech Park",
                "city": "Bangalore",
                "state": "Karnataka",
                "zip_code": "560001",
                "country": "India"
            },
            "created_at": "2023-11-15T10:30:00Z",
            "updated_at": "2023-11-20T14:22:00Z"
        },
        {
            "id": "ord_002",
            "customer_id": "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
            "items": [
                {"product_id": "prod_003", "product_name": "Smartphone", "quantity": 1, "price": 25000.00},
                {"product_id": "prod_007", "product_name": "Phone Case", "quantity": 1, "price": 500.00}
            ],
            "total_amount": 25500.00,
            "status": "shipped",
            "shipping_address": {
                "street": "456 MG Road",
                "city": "Mumbai",
                "state": "Maharashtra",
                "zip_code": "400001",
                "country": "India"
            },
            "created_at": "2023-12-01T14:45:00Z",
            "updated_at": "2023-12-03T09:15:00Z"
        },
        {
            "id": "ord_003",
            "customer_id": "6ba7b811-9dad-11d1-80b4-00c04fd430c9",
            "items": [
                {"product_id": "prod_002", "product_name": "Gaming Console", "quantity": 1, "price": 40000.00},
                {"product_id": "prod_004", "product_name": "4K TV", "quantity": 1, "price": 55000.00},
                {"product_id": "prod_006", "product_name": "Game Controller", "quantity": 2, "price": 3500.00}
            ],
            "total_amount": 102000.00,
            "status": "processing",
            "shipping_address": {
                "street": "789 Electronics City",
                "city": "Delhi",
                "state": "Delhi",
                "zip_code": "110001",
                "country": "India"
            },
            "created_at": "2023-12-05T16:20:00Z",
            "updated_at": "2023-12-05T16:20:00Z"
        }
    ]
    
    mock_customers.extend(customers_data)
    mock_orders.extend(orders_data)

# Initialize mock data
initialize_mock_data()

# Enums for data validation
class CustomerTier(str, Enum):
    BASIC = "basic"
    PREMIUM = "premium"
    ENTERPRISE = "enterprise"

class OrderStatus(str, Enum):
    PENDING = "pending"
    PROCESSING = "processing"
    SHIPPED = "shipped"
    DELIVERED = "delivered"
    CANCELLED = "cancelled"

# Pydantic models for request/response validation
class OrderItem(BaseModel):
    product_id: str = Field(..., min_length=1, description="Unique identifier for the product")
    product_name: str = Field(..., min_length=1, max_length=100, description="Name of the product")
    quantity: int = Field(..., gt=0, description="Quantity of the product")
    price: float = Field(..., gt=0, description="Price per unit of the product")

class CustomerBase(BaseModel):
    email: EmailStr = Field(..., description="Customer's email address")
    first_name: str = Field(..., min_length=1, max_length=50, description="Customer's first name")
    last_name: str = Field(..., min_length=1, max_length=50, description="Customer's last name")
    phone: Optional[str] = Field(None, pattern=r'^\+?[1-9]\d{1,14}$', description="Customer's phone number in E.164 format")
    tier: CustomerTier = Field(CustomerTier.BASIC, description="Customer tier level")

class CustomerCreate(CustomerBase):
    @validator('email')
    def email_must_be_unique(cls, v):
        # Check if email already exists in mock data
        if any(customer['email'] == v for customer in mock_customers):
            raise ValueError('Email already exists')
        return v

class Customer(CustomerBase):
    id: str = Field(default_factory=lambda: str(uuid.uuid4()), description="Unique identifier for the customer")
    created_at: datetime = Field(default_factory=datetime.utcnow, description="Timestamp when customer was created")
    updated_at: datetime = Field(default_factory=datetime.utcnow, description="Timestamp when customer was last updated")
    total_spent: float = Field(0.0, description="Total amount spent by customer")
    visits: int = Field(0, description="Number of times customer has visited")
    last_visit: Optional[datetime] = Field(None, description="Timestamp of last visit")

    class Config:
        schema_extra = {
            "example": {
                "id": "550e8400-e29b-41d4-a716-446655440000",
                "email": "mohit.sharma@example.com",
                "first_name": "Mohit",
                "last_name": "Sharma",
                "phone": "+919876543210",
                "tier": "premium",
                "created_at": "2023-01-15T10:30:00Z",
                "updated_at": "2023-12-01T14:22:00Z",
                "total_spent": 12500.00,
                "visits": 5,
                "last_visit": "2023-12-01T14:22:00Z"
            }
        }

class OrderBase(BaseModel):
    customer_id: str = Field(..., min_length=1, description="ID of the customer who placed the order")
    items: List[OrderItem] = Field(..., min_items=1, description="List of items in the order")
    total_amount: float = Field(..., gt=0, description="Total amount of the order")
    status: OrderStatus = Field(OrderStatus.PENDING, description="Current status of the order")
    shipping_address: dict = Field(..., description="Shipping address for the order")

class OrderCreate(OrderBase):
    @validator('total_amount')
    def validate_total_amount(cls, v, values):
        if 'items' in values:
            calculated_total = sum(item.price * item.quantity for item in values['items'])
            if abs(v - calculated_total) > 0.01:
                raise ValueError('Total amount must match sum of item prices')
        return v

    @validator('customer_id')
    def validate_customer_exists(cls, v):
        # Check if customer exists in mock data
        if not any(customer['id'] == v for customer in mock_customers):
            raise ValueError('Customer does not exist')
        return v

class Order(OrderBase):
    id: str = Field(default_factory=lambda: str(uuid.uuid4()), description="Unique identifier for the order")
    created_at: datetime = Field(default_factory=datetime.utcnow, description="Timestamp when order was created")
    updated_at: datetime = Field(default_factory=datetime.utcnow, description="Timestamp when order was last updated")

    class Config:
        schema_extra = {
            "example": {
                "id": "ord_001",
                "customer_id": "550e8400-e29b-41d4-a716-446655440000",
                "items": [
                    {"product_id": "prod_001", "product_name": "Premium Laptop", "quantity": 1, "price": 85000.00},
                    {"product_id": "prod_005", "product_name": "Wireless Mouse", "quantity": 1, "price": 1200.00}
                ],
                "total_amount": 86200.00,
                "status": "delivered",
                "shipping_address": {
                    "street": "123 Tech Park",
                    "city": "Bangalore",
                    "state": "Karnataka",
                    "zip_code": "560001",
                    "country": "India"
                },
                "created_at": "2023-11-15T10:30:00Z",
                "updated_at": "2023-11-20T14:22:00Z"
            }
        }

class APIKeyHeader(APIKeyHeader):
    def __init__(self):
        super().__init__(name="X-API-Key", auto_error=True)

# API key validation (in production, use a proper authentication system)
VALID_API_KEYS = {
    "xeno_customer_key_2023",
    "xeno_order_key_2023",
    "xeno_admin_key_2023"
}

async def get_api_key(api_key: str = Security(APIKeyHeader())):
    if api_key not in VALID_API_KEYS:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid API Key",
        )
    return api_key

# Create FastAPI app
app = FastAPI(
    title="Xeno CRM - Data Ingestion API",
    description="Secure REST APIs for ingesting customers and orders data",
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc"
)

# Add CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# API endpoints
@app.post("/customers", response_model=Customer, status_code=status.HTTP_201_CREATED,
          summary="Create a new customer",
          description="Creates a new customer record with the provided details")
async def create_customer(
    customer: CustomerCreate,
    api_key: str = Depends(get_api_key)
):
    """
    Create a new customer with the following information:
    - **email**: Customer's email address (must be unique)
    - **first_name**: Customer's first name
    - **last_name**: Customer's last name
    - **phone**: Customer's phone number (optional)
    - **tier**: Customer tier level (basic, premium, or enterprise)
    """
    try:
        # Create customer object
        customer_data = customer.dict()
        customer_data['id'] = str(uuid.uuid4())
        customer_data['created_at'] = datetime.utcnow()
        customer_data['updated_at'] = datetime.utcnow()
        customer_data['total_spent'] = 0.0
        customer_data['visits'] = 0
        customer_data['last_visit'] = None
        
        # Add to mock storage
        mock_customers.append(customer_data)
        
        logger.info(f"Created new customer: {customer_data['email']}")
        return customer_data
        
    except Exception as e:
        logger.error(f"Error creating customer: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Internal server error"
        )

@app.get("/customers", response_model=List[Customer],
         summary="Get all customers",
         description="Retrieves a list of all customers in the system")
async def get_customers(
    skip: int = 0,
    limit: int = 100,
    api_key: str = Depends(get_api_key)
):
    """
    Retrieve all customers with pagination support:
    - **skip**: Number of records to skip (for pagination)
    - **limit**: Maximum number of records to return
    """
    try:
        return mock_customers[skip:skip + limit]
    except Exception as e:
        logger.error(f"Error retrieving customers: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Internal server error"
        )

@app.get("/customers/{customer_id}", response_model=Customer,
         summary="Get customer by ID",
         description="Retrieves a specific customer by their unique identifier")
async def get_customer(
    customer_id: str,
    api_key: str = Depends(get_api_key)
):
    """
    Retrieve a specific customer by their ID:
    - **customer_id**: The unique identifier of the customer
    """
    try:
        customer = next((c for c in mock_customers if c['id'] == customer_id), None)
        if not customer:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Customer not found"
            )
        return customer
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error retrieving customer: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Internal server error"
        )

@app.post("/orders", response_model=Order, status_code=status.HTTP_201_CREATED,
          summary="Create a new order",
          description="Creates a new order for a customer with the provided details")
async def create_order(
    order: OrderCreate,
    api_key: str = Depends(get_api_key)
):
    """
    Create a new order with the following information:
    - **customer_id**: ID of the customer placing the order
    - **items**: List of items in the order
    - **total_amount**: Total amount of the order (must match sum of item prices)
    - **status**: Current status of the order
    - **shipping_address**: Shipping address for the order
    """
    try:
        # Create order object
        order_data = order.dict()
        order_data['id'] = f"ord_{len(mock_orders) + 1:03d}"
        order_data['created_at'] = datetime.utcnow()
        order_data['updated_at'] = datetime.utcnow()
        
        # Add to mock storage
        mock_orders.append(order_data)
        
        # Update customer stats
        for customer in mock_customers:
            if customer['id'] == order_data['customer_id']:
                customer['total_spent'] += order_data['total_amount']
                customer['visits'] += 1
                customer['last_visit'] = datetime.utcnow()
                customer['updated_at'] = datetime.utcnow()
                break
        
        logger.info(f"Created new order: {order_data['id']} for customer: {order_data['customer_id']}")
        return order_data
        
    except Exception as e:
        logger.error(f"Error creating order: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Internal server error"
        )

@app.get("/orders", response_model=List[Order],
         summary="Get all orders",
         description="Retrieves a list of all orders in the system")
async def get_orders(
    skip: int = 0,
    limit: int = 100,
    api_key: str = Depends(get_api_key)
):
    """
    Retrieve all orders with pagination support:
    - **skip**: Number of records to skip (for pagination)
    - **limit**: Maximum number of records to return
    """
    try:
        return mock_orders[skip:skip + limit]
    except Exception as e:
        logger.error(f"Error retrieving orders: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Internal server error"
        )

@app.get("/orders/{order_id}", response_model=Order,
         summary="Get order by ID",
         description="Retrieves a specific order by its unique identifier")
async def get_order(
    order_id: str,
    api_key: str = Depends(get_api_key)
):
    """
    Retrieve a specific order by its ID:
    - **order_id**: The unique identifier of the order
    """
    try:
        order = next((o for o in mock_orders if o['id'] == order_id), None)
        if not order:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Order not found"
            )
        return order
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error retrieving order: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Internal server error"
        )

@app.get("/customers/{customer_id}/orders", response_model=List[Order],
         summary="Get orders by customer",
         description="Retrieves all orders for a specific customer")
async def get_customer_orders(
    customer_id: str,
    skip: int = 0,
    limit: int = 100,
    api_key: str = Depends(get_api_key)
):
    """
    Retrieve all orders for a specific customer:
    - **customer_id**: The unique identifier of the customer
    - **skip**: Number of records to skip (for pagination)
    - **limit**: Maximum number of records to return
    """
    try:
        customer_orders = [o for o in mock_orders if o['customer_id'] == customer_id]
        return customer_orders[skip:skip + limit]
    except Exception as e:
        logger.error(f"Error retrieving customer orders: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Internal server error"
        )

@app.get("/health", summary="Health check", description="Check if the API is running properly")
async def health_check():
    """
    Health check endpoint to verify the API is running correctly
    """
    return {
        "status": "healthy",
        "timestamp": datetime.utcnow().isoformat(),
        "customers_count": len(mock_customers),
        "orders_count": len(mock_orders)
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)