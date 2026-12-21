package org.infinispan.protostream.sampledomain;

import org.infinispan.api.annotations.indexing.Basic;
import org.infinispan.api.annotations.indexing.Indexed;
import org.infinispan.protostream.annotations.ProtoField;

/**
 * A protobuf-annotated test entity holding an embedding, used to exercise the
 * vector functions through UPDATE statements.
 */
@Indexed
public class VectorDoc {

   private String name;
   private float[] embedding;
   private int dim;
   private double norm;
   private boolean invalid;

   @Basic
   @ProtoField(1)
   public String getName() {
      return name;
   }

   public void setName(String name) {
      this.name = name;
   }

   @ProtoField(2)
   public float[] getEmbedding() {
      return embedding;
   }

   public void setEmbedding(float[] embedding) {
      this.embedding = embedding;
   }

   @Basic
   @ProtoField(number = 3, defaultValue = "0")
   public int getDim() {
      return dim;
   }

   public void setDim(int dim) {
      this.dim = dim;
   }

   @Basic
   @ProtoField(number = 4, defaultValue = "0")
   public double getNorm() {
      return norm;
   }

   public void setNorm(double norm) {
      this.norm = norm;
   }

   @Basic
   @ProtoField(number = 5, defaultValue = "false")
   public boolean isInvalid() {
      return invalid;
   }

   public void setInvalid(boolean invalid) {
      this.invalid = invalid;
   }
}
