import React, { useState, useEffect } from 'react';
import axios from 'axios';
import { BarChart, Bar, XAxis, YAxis, CartesianGrid, Tooltip, ResponsiveContainer } from 'recharts';

function ConsumerLoadChart() {
  const [load, setLoad] = useState([]);

  useEffect(() => {
    const fetchLoad = async () => {
      try {
        const response = await axios.get('http://localhost:8000/consumers/load');
        setLoad(response.data.consumers);
      } catch (error) {
        console.error('Error fetching consumer load:', error);
      }
    };
    fetchLoad();
    const interval = setInterval(fetchLoad, 3000);
    return () => clearInterval(interval);
  }, []);

  return (
    <div className="panel">
      <h2>Consumer load</h2>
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
