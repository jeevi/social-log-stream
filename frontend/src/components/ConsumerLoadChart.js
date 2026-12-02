import React, { useState, useEffect } from 'react';
import axios from 'axios';
import { BarChart, Bar, XAxis, YAxis, CartesianGrid, Tooltip, ResponsiveContainer } from 'recharts';
import { API_BASE, CLUSTER_POLL_MS } from '../api';

function ConsumerLoadChart() {
  const [load, setLoad] = useState([]);
  const [error, setError] = useState('');

  useEffect(() => {
    const fetchLoad = async () => {
      try {
        const response = await axios.get(`${API_BASE}/consumers/load`);
        setLoad(response.data.consumers);
        setError('');
      } catch (err) {
        console.error('Error fetching consumer load:', err);
        setError('Consumer load unavailable');
      }
    };
    fetchLoad();
    const interval = setInterval(fetchLoad, CLUSTER_POLL_MS);
    return () => clearInterval(interval);
  }, []);

  return (
    <div className="panel">
      <h2>Consumer load</h2>
      {error && <div className="fault-message">{error}</div>}
      <ResponsiveContainer width="100%" height={220}>
        <BarChart data={load}>
          <CartesianGrid strokeDasharray="3 3" />
          <XAxis dataKey="consumer_id" />
          <YAxis allowDecimals={false} />
          <Tooltip />
          <Bar dataKey="events_processed" fill="#378ADD" radius={[4, 4, 0, 0]} />
        </BarChart>
      </ResponsiveContainer>
    </div>
  );
}

export default ConsumerLoadChart;
