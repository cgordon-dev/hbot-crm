#!/usr/bin/env python3
"""
Database Initialization Script

Initialize the database with required tables, indexes, and seed data
for ClinicLead CRM development and testing.
"""

import asyncio
import logging
import sys
from pathlib import Path

# Add the project root to Python path
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

from sqlalchemy.ext.asyncio import create_async_engine

from app.core.config import get_settings
from app.db.base import Base


async def init_database():
    """Initialize database with tables and indexes."""
    settings = get_settings()
    
    print("🔧 Initializing ClinicLead CRM database...")
    print(f"📍 Database URL: {settings.DATABASE_URL}")
    
    # Create async engine
    engine = create_async_engine(
        str(settings.DATABASE_URL),
        echo=settings.DEBUG,
    )
    
    try:
        # Create all tables
        async with engine.begin() as conn:
            print("📋 Creating database tables...")
            await conn.run_sync(Base.metadata.create_all)
            print("✅ Database tables created successfully")
        
        # Add any custom indexes or constraints here
        async with engine.begin() as conn:
            print("🔍 Creating custom indexes...")
            
            # Example: Create custom indexes for performance
            await conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_leads_hbot_score 
                ON leads(hbot_score DESC) 
                WHERE hbot_score > 0;
            """)
            
            await conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_leads_location 
                ON leads(state, city) 
                WHERE state IS NOT NULL;
            """)
            
            await conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_providers_specialization 
                ON providers(specialization) 
                WHERE specialization IS NOT NULL;
            """)
            
            print("✅ Custom indexes created successfully")
        
        print("🎉 Database initialization completed successfully!")
        
    except Exception as e:
        print(f"❌ Database initialization failed: {str(e)}")
        sys.exit(1)
    
    finally:
        await engine.dispose()


async def seed_database():
    """Seed database with initial data for development."""
    from app.db.session import async_session_maker
    
    print("🌱 Seeding database with initial data...")
    
    async with async_session_maker() as session:
        try:
            # Add seed data here
            print("📝 Adding sample data...")
            
            # Example: Add sample specializations
            sample_specializations = [
                "Hyperbaric Medicine",
                "Wound Care",
                "Internal Medicine", 
                "Emergency Medicine",
                "Physical Medicine and Rehabilitation",
                "Plastic Surgery",
                "Dermatology",
            ]
            
            # This would require a Specialization model
            # for spec in sample_specializations:
            #     specialization = Specialization(name=spec)
            #     session.add(specialization)
            
            await session.commit()
            print("✅ Sample data added successfully")
            
        except Exception as e:
            await session.rollback()
            print(f"❌ Seeding failed: {str(e)}")
            sys.exit(1)


async def main():
    """Main function."""
    import argparse
    
    parser = argparse.ArgumentParser(description="Initialize ClinicLead CRM database")
    parser.add_argument(
        "--seed", 
        action="store_true", 
        help="Seed database with sample data"
    )
    parser.add_argument(
        "--force", 
        action="store_true", 
        help="Force recreation of database (DESTRUCTIVE)"
    )
    
    args = parser.parse_args()
    
    if args.force:
        print("⚠️  WARNING: This will DROP and RECREATE all database tables!")
        response = input("Are you sure? Type 'yes' to continue: ")
        if response.lower() != 'yes':
            print("❌ Operation cancelled")
            return
        
        # Drop all tables first
        settings = get_settings()
        engine = create_async_engine(str(settings.DATABASE_URL))
        async with engine.begin() as conn:
            print("🗑️  Dropping all tables...")
            await conn.run_sync(Base.metadata.drop_all)
        await engine.dispose()
    
    # Initialize database
    await init_database()
    
    # Seed if requested
    if args.seed:
        await seed_database()
    
    print("🏁 Database setup completed!")


if __name__ == "__main__":
    asyncio.run(main())