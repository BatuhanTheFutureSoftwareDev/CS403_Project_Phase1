from . import Clock

class LamportClock(Clock):
  def __init__(self, replica_id):
    self._id = replica_id
    self._timestamp = 0

  @property
  def id(self):
    return self._id
  
  @property
  def timestamp(self):
    return self._timestamp
  
  def inc(self):
    self._timestamp += 1

  def update(self, received):
    if received is None:
      self._timestamp += 1
    else:
      self._timestamp = max(received, self.timestamp) + 1

  # def __str__(self):
  #   return str(self._timestamp)

  def __str__(self):
    return str(f"Clock id: {self._id} at {self._timestamp}")