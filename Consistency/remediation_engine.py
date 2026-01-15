"""
Enterprise IQ - Remediation Engine
Manages remediation tasks for data quality issues
"""

from typing import Dict, List, Any, Optional
from datetime import datetime
import uuid


class RemediationEngine:
    """Manages remediation tasks"""
    
    def __init__(self):
        # In-memory storage (in production, this would be a database)
        self._remediations: Dict[str, Dict[str, Any]] = {}
    
    def get_remediations(self, project_id: str, lane: Optional[str] = None,
                        status: Optional[str] = None, 
                        issue_type: Optional[str] = None) -> List[Dict[str, Any]]:
        """Get all remediations with optional filters"""
        results = []
        for rem_id, rem in self._remediations.items():
            if rem.get("project_id") != project_id:
                continue
            if lane and rem.get("lane") != lane:
                continue
            if status and rem.get("status") != status:
                continue
            if issue_type and rem.get("issue_type") != issue_type:
                continue
            results.append(rem)
        return results
    
    def get_remediation_summary(self, project_id: str) -> Dict[str, Any]:
        """Get summary of remediations"""
        all_rems = self.get_remediations(project_id)
        
        summary = {
            "total": len(all_rems),
            "by_lane": {},
            "by_status": {}
        }
        
        for rem in all_rems:
            lane = rem.get("lane", "unknown")
            status = rem.get("status", "unknown")
            
            summary["by_lane"][lane] = summary["by_lane"].get(lane, 0) + 1
            summary["by_status"][status] = summary["by_status"].get(status, 0) + 1
        
        return summary
    
    def create_remediation(self, remediation_data: Dict[str, Any]) -> Dict[str, Any]:
        """Create a new remediation task"""
        remediation_id = str(uuid.uuid4())
        
        # Determine lane based on issue type
        issue_type = remediation_data.get("issue_type", "")
        if "format" in issue_type.lower():
            lane = "autonomous"
        elif "referential" in issue_type.lower():
            lane = "assisted"
        else:
            lane = "advisory"
        
        remediation = {
            "id": remediation_id,
            "project_id": remediation_data.get("project_id", "default"),
            "table_name": remediation_data.get("table_name"),
            "schema_name": remediation_data.get("schema_name", "dbo"),
            "column_name": remediation_data.get("column_name"),
            "title": remediation_data.get("title"),
            "description": remediation_data.get("description"),
            "issue_type": remediation_data.get("issue_type"),
            "affected_records": remediation_data.get("affected_records", 0),
            "suggested_action": remediation_data.get("suggested_action"),
            "parameters": remediation_data.get("parameters", {}),
            "priority": remediation_data.get("priority", "medium"),
            "lane": lane,
            "status": "pending",
            "created_at": datetime.utcnow().isoformat(),
            "created_by": remediation_data.get("created_by", "system"),
            "progress": 0,
            "total_records": remediation_data.get("affected_records", 0)
        }
        
        self._remediations[remediation_id] = remediation
        return remediation
    
    def approve_remediation(self, remediation_id: str, approver: str) -> Optional[Dict[str, Any]]:
        """Approve a remediation task"""
        if remediation_id not in self._remediations:
            return None
        
        remediation = self._remediations[remediation_id]
        
        if remediation["status"] != "pending":
            return {"error": f"Cannot approve remediation in {remediation['status']} status"}
        
        remediation["status"] = "running"
        remediation["approved_at"] = datetime.utcnow().isoformat()
        remediation["approved_by"] = approver
        
        return remediation
    
    def pause_remediation(self, remediation_id: str) -> Optional[Dict[str, Any]]:
        """Pause a running remediation"""
        if remediation_id not in self._remediations:
            return None
        
        remediation = self._remediations[remediation_id]
        
        if remediation["status"] != "running":
            return {"error": f"Cannot pause remediation in {remediation['status']} status"}
        
        remediation["status"] = "paused"
        remediation["paused_at"] = datetime.utcnow().isoformat()
        
        return remediation
    
    def get_progress(self, remediation_id: str) -> Optional[Dict[str, Any]]:
        """Get progress of a remediation"""
        if remediation_id not in self._remediations:
            return None
        
        remediation = self._remediations[remediation_id]
        
        return {
            "id": remediation_id,
            "status": remediation["status"],
            "progress": remediation.get("progress", 0),
            "total_records": remediation.get("total_records", 0),
            "processed_records": int(remediation.get("progress", 0) * remediation.get("total_records", 0) / 100),
            "started_at": remediation.get("approved_at"),
            "updated_at": datetime.utcnow().isoformat()
        }
    
    def dismiss_remediation(self, remediation_id: str, reason: Optional[str] = None) -> Optional[Dict[str, Any]]:
        """Dismiss/cancel a remediation"""
        if remediation_id not in self._remediations:
            return None
        
        remediation = self._remediations[remediation_id]
        
        remediation["status"] = "dismissed"
        remediation["dismissed_at"] = datetime.utcnow().isoformat()
        remediation["dismissal_reason"] = reason
        
        return remediation


# Global engine instance
_engine: Optional[RemediationEngine] = None


def get_remediation_engine() -> RemediationEngine:
    """Get the global remediation engine instance"""
    global _engine
    if _engine is None:
        _engine = RemediationEngine()
    return _engine

