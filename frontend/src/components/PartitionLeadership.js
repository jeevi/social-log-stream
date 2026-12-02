import React, { useState, useEffect } from 'react';
import axios from 'axios';
import { API_BASE, CLUSTER_POLL_MS } from '../api';

function PartitionLeadership() {
  const [partitions, setPartitions] = useState([]);
  const [topic, setTopic] = useState('');
  const [error, setError] = useState('');

  useEffect(() => {
    const fetchLeadership = async () => {
      try {
        const response = await axios.get(`${API_BASE}/partitions/leadership`);
        setPartitions(response.data.partitions || []);
        setTopic(response.data.topic || '');
        setError(response.data.error || '');
      } catch (err) {
        console.error('Error fetching partition leadership:', err);
        setError('Partition leadership unavailable');
      }
    };
    fetchLeadership();
    const interval = setInterval(fetchLeadership, CLUSTER_POLL_MS);
    return () => clearInterval(interval);
  }, []);

  return (
    <div className="panel">
      <h2>Partition leadership</h2>
      <p className="panel-subtitle">{topic}</p>
      {error && <div className="fault-message">{error}</div>}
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
              <td>
                <span className="leader-badge">
                  {p.leader === -1 || p.leader == null ? 'No leader' : `Broker ${p.leader}`}
                </span>
              </td>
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
