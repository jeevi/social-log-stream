import React, { useState, useEffect } from 'react';
import axios from 'axios';

function PartitionLeadership() {
  const [partitions, setPartitions] = useState([]);
  const [topic, setTopic] = useState('');

  useEffect(() => {
    const fetchLeadership = async () => {
      try {
        const response = await axios.get('http://localhost:8000/partitions/leadership');
        setPartitions(response.data.partitions || []);
        setTopic(response.data.topic || '');
      } catch (error) {
        console.error('Error fetching partition leadership:', error);
      }
    };
    fetchLeadership();
    const interval = setInterval(fetchLeadership, 3000);
    return () => clearInterval(interval);
  }, []);

  return (
    <div className="panel">
      <h2>Partition leadership</h2>
      <p className="panel-subtitle">{topic}</p>
      <table className="leadership-table">
        <thead>
          <tr>
            <th>Partition</th>
            <th>Leader</th>
            <th>Replicas</th>
            <th>In-sync replicas</th>
          </tr>
        </thead>
        <tbody>
          {partitions.map((p) => (
            <tr key={p.partition}>
              <td>{p.partition}</td>
              <td><span className="leader-badge">Broker {p.leader}</span></td>
              <td>{p.replicas.join(', ')}</td>
              <td>{p.in_sync_replicas.join(', ')}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

export default PartitionLeadership;
